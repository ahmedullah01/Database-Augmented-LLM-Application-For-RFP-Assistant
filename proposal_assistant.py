"""
AI Proposal Assistant - Phase 3 pipeline (SYNTHETIC DATA ONLY)

Pipeline
  1. RFP -> summary (prompt P1) -> rule check against the RFP text -> small AI edits if needed (P6); optional best-of-N
  2. Summary + database -> client draft   (prompt P2, upgraded)
  3. Draft -> automatic mechanical fixes -> rule checker (no AI) -> small AI edits (prompt P5), max 2 rounds.
     A repair is kept ONLY if it improves the rule score; otherwise the previous draft is kept.
  4. Draft -> strict review (P3). The reviewer's violations whose quote really occurs in the draft go to one more
     small-edit round (P5); the fixed draft is kept only if the rule score does not drop (03_review_fixes.md).
     Then clarification questions + matrix (P4) on the final draft; abbreviations the RFP never uses are
     removed with small edits (P7).
  5. Manual-input checklist extracted from the draft
  6. 09_list_check.md: RFP lists (levies, records, contents) that the summary or draft copied only partly (hint, not scored)

Why pages 72-78, 102 and 113: they hold the instructions to bidders, the data-delay relief and the acceptance
criteria. Without them the AI asks clarification questions that the RFP already answers (two-lot rule, person-months,
bid securing declaration).

Setup (Windows):
  pip install google-genai mysql-connector-python pymupdf
  pip install groq            (only if you want --provider groq)
  setx MYSQL_PASSWORD "..."   setx GEMINI_API_KEY "..."   setx GROQ_API_KEY "..."

Example:
  python proposal_assistant.py --rfp FBR_RFP.pdf --pages "4-5,17-31,72-93,102,113" ^
      --service "Internal Controls Review" --industry Logistics ^
      --focus "Lot 5 - Private bonded warehouses Sindh and Balochistan" --name fbr

Useful options:
  --dry-run             build prompts only, no AI call
  --max-fix-rounds N    repair rounds after the rule checkers (default 2 for the draft, 1 for the summary, 0 = off)
  --summary-candidates N  write the RFP summary N times in parallel and keep the best one (default 1)
  Environment: GEMINI_STREAM=1 (keeps long calls alive), GEMINI_TIMEOUT_SECONDS (default 600),
               GEMINI_THINKING_LEVEL, GEMINI_FAST_MODEL
  --no-review / --no-questions   skip those AI steps (each is one long call)
  --reuse-summary FILE  reuse an earlier 01_rfp_summary.md instead of calling the AI again (use the same --pages)
  --no-auto-pages       do not add key PDF pages automatically (role minimums, which-document-prevails, marks)
  --no-review-repair    do not fix the reviewer's findings (review and questions then run in parallel again)
  --sequential          run review and questions one after another instead of in parallel
  --provider groq       use Groq where the prompt fits its free-tier limits (else Gemini is used)
  --review-provider X   use a different provider for the review step (avoids self-grading bias)
"""
import argparse
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

DB_CONFIG = dict(
    host=os.getenv("MYSQL_HOST", "localhost"),
    user=os.getenv("MYSQL_USER", "root"),
    password=os.getenv("MYSQL_PASSWORD", ""),
    database="proposal_assistant",
)
MODEL = os.getenv("GEMINI_MODEL", "gemini-3.8-flash")
FALLBACK_MODELS = [m.strip() for m in os.getenv("GEMINI_FALLBACK_MODELS", "gemini-3.7-flash,gemini-3.6-flash").split(",") if m.strip()]
FAST_MODEL = os.getenv("GEMINI_FAST_MODEL", "")            # optional lighter model for questions and small edits
TIMEOUT_SECONDS = int(os.getenv("GEMINI_TIMEOUT_SECONDS", "600"))   # a call that hangs longer than this is cancelled and retried
STREAM = os.getenv("GEMINI_STREAM", "0") == "1"                      # set to 1 if your connection keeps dropping on long calls
THINKING_LEVEL = os.getenv("GEMINI_THINKING_LEVEL", "")    # optional: minimal / low / medium / high (less thinking = faster)
GROQ_MODEL = os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")        # check the current name in the Groq console
GROQ_MAX_PROMPT_TOKENS = int(os.getenv("GROQ_MAX_PROMPT_TOKENS", "5000"))  # free tier allows only ~6-8k tokens per minute
DEFAULT_PROVIDER = os.getenv("LLM_PROVIDER", "gemini")
TEMPERATURE = float(os.getenv("LLM_TEMPERATURE", "0.2"))                # low = more consistent drafts
MAX_OUTPUT_TOKENS = int(os.getenv("MAX_OUTPUT_TOKENS", "24000"))
MAX_RFP_CHARS = 120_000
MAX_SECTIONS_CHARS = 6_000


class LLMError(RuntimeError):
    pass


# ---------------------------------------------------------------- database
def run_query(sql, params=()):
    import mysql.connector
    conn = mysql.connector.connect(**DB_CONFIG)
    try:
        cur = conn.cursor(dictionary=True)
        cur.execute(sql, params)
        return cur.fetchall()
    finally:
        conn.close()


def as_text(rows):
    if not rows:
        return "(no rows found)"
    cols = list(rows[0].keys())
    lines = [" | ".join(cols)]
    for r in rows:
        lines.append(" | ".join(str(r[c]) for c in cols))
    return "\n".join(lines)


def get_won_sections(service, industry):
    return run_query(
        """SELECT p.proposal_id, c.industry, s.service_name, ps.section_name, ps.content
           FROM proposal_sections ps
           JOIN proposals p ON ps.proposal_id = p.proposal_id
           JOIN clients c   ON p.client_id    = c.client_id
           JOIN services s  ON p.service_id   = s.service_id
           WHERE p.status = 'Won' AND (s.service_name = %s OR c.industry = %s)
           ORDER BY (s.service_name = %s) DESC, p.submitted_date DESC
           LIMIT 12""",
        (service, industry, service))


def get_pricing(service):
    won = run_query(
        """SELECT COUNT(*) AS won_count, MIN(fee_pkr) AS min_fee,
                  ROUND(AVG(fee_pkr)) AS avg_fee, MAX(fee_pkr) AS max_fee,
                  ROUND(AVG(duration_weeks),1) AS avg_weeks
           FROM proposals p JOIN services s ON p.service_id = s.service_id
           WHERE p.status = 'Won' AND s.service_name = %s""", (service,))
    lost = run_query(
        """SELECT COUNT(*) AS lost_count,
                  ROUND(AVG(fee_pkr / client_budget_pkr), 2) AS avg_fee_to_budget_ratio
           FROM proposals p JOIN services s ON p.service_id = s.service_id
           WHERE p.status = 'Lost' AND s.service_name = %s""", (service,))
    return "WON proposals:\n" + as_text(won) + "\n\nLOST proposals:\n" + as_text(lost)


def get_experience(service):
    # NOTE: proposal_date is when the proposal was submitted. It is NOT a completion date.
    return run_query(
        """SELECT c.client_name, c.industry, s.service_name,
                  p.submitted_date AS proposal_date, t.member_name, t.role
           FROM proposals p
           JOIN clients c ON p.client_id = c.client_id
           JOIN services s ON p.service_id = s.service_id
           JOIN team_members t ON p.lead_member_id = t.member_id
           WHERE p.status = 'Won'
             AND (s.service_name = %s
                  OR s.category = (SELECT category FROM services WHERE service_name = %s))
           ORDER BY p.submitted_date DESC LIMIT 10""", (service, service))


def get_team_names():
    """All staff names in the database. Used only by the rule checker (names must not appear in client text)."""
    try:
        return [r["member_name"] for r in run_query("SELECT member_name FROM team_members")]
    except Exception as e:  # the checker still works without it
        print(f"  (could not read team_members for the name check: {str(e)[:80]})")
        return []


def clip(text, limit):
    return text if len(text) <= limit else text[:limit] + "\n...[clipped to protect your free-tier quota]"


# ---------------------------------------------------------------- prompts
# P1 is intentionally unchanged.
P1 = """You are a senior proposal analyst at a top-tier consulting firm. Read the RFP below and extract:
1. Client, industry, RFP reference, and procurement method (e.g. LCBS, Two-Envelope)
2. Scope of work (in-scope and out-of-scope, separately, citing RFP/TOR clause numbers)
3. Deliverables (table with ID, Deliverable, Due Date, Minimum Contents)
4. Timeline and deadlines (include pre-bid, clarification deadline, submission deadline, execution duration, post-acceptance support)
5. Mandatory eligibility & submission requirements (as a numbered checklist with required forms/evidence)
6. Evaluation criteria, sub-components, and weights (copy the marks exactly as the RFP states them)
7. Budget signals, securities, and payment milestones
8. Key personnel: for every required role, the minimum qualification and years of experience exactly as the RFP states them. If the pages below do not state them, write "Not stated in the pages provided".
9. Methods the RFP prescribes: standards, sampling and testing rules, evidence each finding must carry, how findings must be classified, site-visit and escalation rules. Copy the RFP's own wording and categories with their clause or page.
10. Risks, operational dependencies, or unclear points we should ask the client about
11. Inconsistencies inside the RFP: where two parts disagree or a value is left blank, quote both places with their clause or page, and say whether the RFP itself states which part prevails.

Rules:
- Use only what is written in the RFP text below. Add NO outside knowledge: no tax rates, laws, agencies, standards, abbreviations, formalities or numbers that do not appear in the text.
- Cite the clause, form or PDF page for every point.
- Copy numbers, dates and amounts exactly. Do not calculate totals or regroup categories unless the RFP does so itself.
- If something is not stated, write "Not stated in the pages provided". If a point depends on a page that is not in the RFP text below, say so instead of guessing.
- When the RFP gives a list (duties and levies, record types, deliverable contents, forms), copy the whole list; never shorten it.
- Item 9: before writing a question, search the whole RFP text below. If any clause answers it, do not ask it; list it under
  "Already answered by the RFP" with the clause and page. Never ask a question whose premise needs outside knowledge
  (for example a tax authority or rate the RFP does not name).
- Plain text only: write symbols as characters (≥, ≤, ×) and never use LaTeX or $...$ (no $\\ge$, no $L_1$, no $180 + 28 = 208$).
  Use short tables or bullets.

BID FOCUS (what we are bidding for, if specified): <<FOCUS>>

RFP TEXT:
<<RFP>>"""

P2 = """You are a senior consulting partner writing a CLIENT-FACING proposal to the standard of a top-tier advisory firm: executive clarity, client-centric framing, "why before how", evidence-backed methodology, no filler.

BID FOCUS (what we are bidding for, if specified): <<FOCUS>>
If the RFP has several lots or packages, write for the BID FOCUS only and say so once.

LISTS: whenever the RFP gives a list (duties and levies, record types, transaction types, deliverable contents), copy the
whole list in every place you mention it; never shorten it.
CLAUSES: cite a clause number only where the RFP SUMMARY shows that clause for that topic. Never build a clause or
section number yourself (for example by adding a sub-number to a section the summary names); if unsure, cite the page.
NUMBERS IN CONTEXT: use a number from the RFP only for the same event or item the RFP attaches it to. A time limit the
RFP sets for one event (for example an incident report) must not be reused for another (for example an escalation).
HEADINGS: every topic named in a heading gets at least one concrete procedure under that heading.

TONE: formal, respectful and neutral toward the client. Describe the client's stated objectives and requirements. Never imply that the client has failed, is exposed, or lacks controls. No superlatives, no marketing claims.

REQUIRED STRUCTURE (keep these headings in this order; where the RFP defines evaluation categories, follow their order inside sections 3 to 6):

1. Executive Summary (150-220 words, hard limit). Open with the client's stated objective in the RFP's own terms. Present our proposed solution. Give 3 differentiators, each a concrete feature of OUR METHOD that answers a stated RFP requirement (never claims about the firm's size, reputation or past results). Close with the delivery commitment (duration, key deliverables).

2. Understanding of Client Requirements (max 350 words): 3 to 5 analytical themes (objectives, legal/regulatory basis, operational constraints, evaluation priorities). Cite clause or form numbers ONLY if they appear in the RFP SUMMARY.

3. Firm Credentials & Relevant Experience (max 250 words): for each RFP experience category, state in one line what the RFP scores, then the evidence we will attach, written as [MANUAL INPUT REQUIRED: ...] (schedule of completed engagements, completion certificates, form number, etc.). Write NO sentence that asserts the firm's experience, capability or track record, and never say evidence "is provided" or "is verified": write "will be attached". Do not list database records here.

4. Proposed Approach & Methodology (max 1,400 words; each methodology sub-section max 180 words):
   a) "Why before how": 3 to 5 sentences on the risk the audit design addresses, drawn from the RFP's own objectives.
   b) One consistent stage model: stage names and day ranges anchored to the RFP's fixed deliverable due dates.
   c) If the RFP lists methodology sub-criteria, give one labelled sub-section per sub-criterion, in the RFP's own order, each stating specific procedures, outputs and evidence. Cover at minimum (adapted to the actual RFP): understanding and legal/regulatory criteria; reconciliation, revenue testing, analytics and sampling; physical verification; deployment and coverage plan; evidence integrity, independence, quality review, safety and data security.
   c2) Where the RFP SUMMARY asks for them, state concretely: for sampling, the population, selection logic and the
       parameters the RFP sets; for data, how completeness is tested before reliance; how every site or unit in scope is
       covered and recorded; how findings are classified and what evidence each finding carries (use the RFP's own
       categories and evidence items, copied from the RFP SUMMARY); how matters are escalated. Use the RFP's own words and
       clauses. A method, category, threshold or evidence item that the RFP SUMMARY does not state must be tagged
       [PROPOSED: the item; team to confirm] or left out.
   d) A Risk-to-Control-to-Evidence table with columns: Engagement risk | Audit procedure | Evidence retained | RFP clause.
   e) Cite only laws, standards and clause numbers that appear in the RFP SUMMARY. For any other legal citation: omit it, or tag it [OUTSIDE RFP: verify].
   f) Operational specifics that the RFP does not state (named locations or offices, numeric thresholds, tools, sampling techniques, technical standards such as encryption or hashing methods, equipment, seals, named forms or document types, goods or cargo types, escort or staffing arrangements) are allowed ONLY if tagged [PROPOSED: the item; team to confirm]. This applies in every section, including the Executive Summary. Use at most 8 such tags; leave out a specific rather than state it untagged.

5. Scope of Work & Deliverables (max 700 words): In-Scope and Out-of-Scope for the BID FOCUS only, then a table: ID | Deliverable | Stage | Due date (copied from the RFP) | Minimum contents (from the RFP). Every deliverable ID in the RFP SUMMARY appears once in this table, under the stage where it starts; if a deliverable recurs (for example progress or exception reports), say "recurring" in its row instead of repeating the row.

6. Engagement Partner & Audit Team Competence (max 350 words): a table: Role | RFP minimum qualification (copy exactly from the RFP SUMMARY; never change years or credentials) | Proposed person: [MANUAL INPUT REQUIRED: name, CV, evidence]. Mention only commitments the firm can make (for example reviewer independence, full-time deployment), never that the team already meets the criteria or "is structured in accordance with" them.

7. Timeline & Governance (max 300 words): a stage table using ONLY dates and durations fixed by the RFP; write [MANUAL INPUT REQUIRED: team to plan detailed weekly schedule] for anything else. Add governance checkpoints (inception sign-off, interim review, quality review before the final report).

8. Commercial Proposal (max 250 words): structure only (fixed lump sum, payment milestones exactly as the RFP states, inclusions). No fee figures. Write [MANUAL INPUT REQUIRED: lump-sum fee in PKR - financial envelope only]. Quote an amount only if the RFP itself states it. Never say a security, form or statement "is provided" or "has been submitted"; write "will be provided".

9. INTERNAL NOTES (remove before submission; max 900 words): place after a horizontal rule, with these sub-sections:
   A. Assumptions and scope questions (if the RFP already answers a point, say so and cite the clause). Never write that a clarification was submitted or that anything was verified or confirmed: nobody has done that yet. Never state penalties, waivers or consequences that the RFP SUMMARY does not state.
   B. Evidence candidates from the firm database: a table Client | Sector | Service | Proposal submitted (date), taken ONLY from the TEAM EXPERIENCE RECORDS. Label it: "proposals submitted; completion and client permission unverified - not for client text". Then, for each RFP experience category, say plainly whether any record matches it; if none, write "No matching record".
   C. Candidate staff seen in the database (name and role only), labelled "suggestions only - qualifications unverified against RFP minimums".
   D. Pricing context: show the database figures (call them won proposals, not completed engagements), then state whether they are comparable (service, size, duration, fixed vs variable price). If they are not comparable, write "not comparable". Do not recommend a price or bidding strategy beyond restating how the RFP selects the winner.
   E. Items that came from outside the RFP: list, in words, exactly the items you tagged as proposed or outside the RFP in sections 1 to 8, and nothing else.
   F. Submission checklist with every box UNCHECKED: use "[ ]" and never "[x]".

HARD RULES (non-negotiable):
1. No invented facts: never invent firm age, partner counts, ratings, certifications, client names, completion dates, people or fees.
2. Named people never appear in client-facing text (sections 1 to 8).
3. Database client names never appear in client-facing text. Database records are proposals, never "completed" work. Never write "led", "delivered", "provided", "designed" or "executed" about them, and never call a client a reference.
4. No capability assertions: never write "our firm has/maintains/possesses...", "proven track record", "extensive experience", "world-class", "industry-leading", "seamless", "fully compliant", "strictly fulfills".
5. No fee or PKR figures in client-facing text, except amounts quoted in the RFP itself.
6. Every number with a unit (days, weeks, months, years, %, PKR) must appear in the RFP SUMMARY, be derived directly from its dates, or carry a [PROPOSED: ...] tag.
7. Placeholders use ONLY these forms: [MANUAL INPUT REQUIRED: what exactly is needed], [PROPOSED: the specific item; team to confirm], [OUTSIDE RFP: the specific item; verify]. Always name the specific item inside the tag. Never [TBD] or [TO CONFIRM].
8. No scope creep: do not add in-scope tasks that the RFP does not mention. Put ideas in INTERNAL NOTES.
9. One stage model everywhere (Approach, Deliverables, Timeline, Commercial). Use "Stage", never mix in "Phase".
10. Internal remarks, questions and checklists appear only inside INTERNAL NOTES.
11. Use the RFP's own terminology (for example WeBOC, Goods Declarations, ISAE 3000, ISRS 4400, AEO, LCBS when the RFP uses them).
12. Role minimums (qualification and years) come ONLY from the RFP SUMMARY. If the RFP SUMMARY does not state a role's minimum, write [MANUAL INPUT REQUIRED: role minimum from the RFP annex] instead of guessing. Never add qualifications or credentials the RFP SUMMARY does not list.
13. In INTERNAL NOTES, describe tags in words; do not repeat tag syntax there.
14. Length: about 4,500 words in total including INTERNAL NOTES, never more than 5,500. Respect the section word limits above. Keep tables compact. Finish the whole document, including INTERNAL NOTES.

Before answering, silently check your draft against every rule above and correct any violation. Do not mention this check.

RFP SUMMARY:
<<SUMMARY>>

WINNING SECTIONS FROM PAST PROPOSALS (tone and structure inspiration only; adapt to this client):
<<SECTIONS>>

PRICING CONTEXT (internal only; never in client-facing text):
<<PRICING>>

TEAM EXPERIENCE RECORDS (from the database; proposals submitted, completion unverified):
<<EXPERIENCE>>"""

P3 = """Act as a strict RFP evaluator and proposal quality reviewer. Compare the DRAFT with the RFP SUMMARY and the database TEAM EXPERIENCE RECORDS.

SCORING DISCIPLINE: start each criterion at its maximum and deduct for every violation you can QUOTE from the draft. Give no credit for effort or length. Do not round up. Do not give more than 95 in total unless you found zero violations after checking every item below, and say what you checked. Cite exact quotes as evidence.

A. DRAFT READINESS SCORE (out of 100), as a table: Criterion | Max | Score | Evidence
   1. Faithfulness, no fabrication (30): any requirement, role minimum, qualification, number, tool, standard or form detail that is not in the RFP SUMMARY (even if plausible); invented facts; named people in client text; database client names in client text; proposals presented as completed/led/delivered work; capability assertions ("our firm has", "proven", "extensive", "strictly fulfills"); legal citations, thresholds, locations, tools, standards, equipment or document types not in the RFP and not tagged (check the Executive Summary too); clause numbers that are not in the RFP SUMMARY; an RFP number reused for a different event than the RFP attaches it to; fee figures in client text.
   2. RFP coverage (25): every mandatory requirement, deliverable, evaluation category and methodology sub-criterion addressed; deduct when a heading names a topic (for example safety) that the text under it never addresses.
   3. Methodology depth and specificity (20): concrete procedures, evidence and outputs rather than restated scope; each methodology sub-criterion answered.
   4. Internal notes quality (10): database evidence labelled unverified, gaps stated, pricing comparability stated honestly, checklist boxes unchecked, questions not already answered by the RFP, the list of outside items matching the tags actually used, no claim that anything was already submitted or verified.
   5. Consistency and format (10): same stage model and deliverable mapping everywhere, correct RFP terminology, placeholders only in the three allowed forms, internal notes cleanly isolated.
   6. Client-appropriate tone (5): neutral and respectful, no implied failings of the client, no marketing language.

B. VIOLATIONS FOUND: a numbered list, each with the section, the exact quote in double quotes copied character-for-character from the draft (it is checked automatically and used to fix the draft), and what is wrong. One violation per item.

C. RFP TECHNICAL MARKS: using the RFP's own evaluation categories and marking scheme, give a mark range ONLY for categories with enough evidence in the draft. List the other categories under 'Missing inputs' without scoring. Do not compute an overall technical total.

D. MANDATORY REQUIREMENTS AUDIT: table of requirement | Covered / Partly / Missing | where. "Covered" means the client-facing text (sections 1 to 8) actually addresses it. An item that appears only as an unchecked line in the INTERNAL NOTES checklist is "Missing" or "Partly", never "Covered". Never write that something is "confirmed" unless the draft says it is evidenced.

E. TOP 10 FIXES, most important first. A fix must not bring in facts that are not in the RFP SUMMARY (places, numbers, tools, people, standards); where something specific is needed, recommend a [PROPOSED: ...; team to confirm] tag instead.

RFP SUMMARY:
<<SUMMARY>>

TEAM EXPERIENCE RECORDS (database):
<<EXPERIENCE>>

DRAFT:
<<DRAFT>>"""

P4 = """Prepare two INTERNAL working documents for the bid team (not for the client).

A) Client Clarification Questions (to submit via the official portal before the clarification deadline):
- Base them on genuine ambiguities, missing annexures or tolerances, data SLAs and operational risks identified in the RFP SUMMARY and the INTERNAL NOTES.
- Before writing a question, check the RFP SUMMARY: if the RFP already answers it (including precedence clauses such as "the data sheet prevails"), do NOT ask it; list it instead under "Already answered by the RFP" with the clause.
- Number the questions, keep each to one crisp formal sentence, and cite the relevant RFP/TOR clause.
- Use only facts from the RFP SUMMARY. Do not add formalities (notarisation, stamp paper, affidavits), tools, agencies or abbreviations that the RFP SUMMARY does not mention. Write registrations, forms and authorities exactly as the RFP SUMMARY writes them; never expand an abbreviation yourself or name a body the summary does not name.
- If the RFP answers a point only partly, say what it does state and ask only about the remaining gap.
- Keep wording neutral and non-leading: ask, do not propose a remedy, mechanism or answer inside the question.

B) Comprehensive RFP Compliance & Action Matrix (Markdown table):
Columns: `RFP Clause / Requirement | Proposal Section | Status (Covered / Partly / Missing) | Exact Manual Input / Form Needed | Owner Role`
Cite only clauses and forms that appear in the RFP SUMMARY; if the form for an item is not stated, write "form not stated in the RFP SUMMARY".
Write symbols as characters (≥), never LaTeX.

RFP SUMMARY:
<<SUMMARY>>

DRAFT:
<<DRAFT>>"""

P5 = """You are fixing specific issues in a proposal draft. Do NOT rewrite the draft. Output ONLY a list of small edits, in exactly this format, one block per edit, with nothing before, between or after the blocks:

<<<FIND
text copied character-for-character from the draft (one line or a few lines; it must occur exactly once)
>>>REPLACE
the corrected text
<<<END

Rules:
- To delete text, leave the REPLACE part empty.
- To add something missing at the end of the document (for example a missing INTERNAL NOTES section), use a block that starts with <<<APPEND and ends with <<<END (no FIND part).
- Make the smallest change that fixes each issue. Do not touch anything else.
- Never invent facts. Where information is missing, write [MANUAL INPUT REQUIRED: what exactly is needed].
- Named person in client text: replace the name with [MANUAL INPUT REQUIRED: name, CV, evidence].
- Database client name in client text: remove it (records belong only in INTERNAL NOTES).
- Capability or superlative claim: delete it, or replace it with [MANUAL INPUT REQUIRED: evidence].
- Number, fee or legal citation not in the RFP SUMMARY: delete it, or tag it [PROPOSED: the item; team to confirm] or [OUTSIDE RFP: the item; verify].
- Missing deliverable: add one short table row using only facts from the RFP SUMMARY.
- Role minimum not stated in the RFP SUMMARY: replace the years and qualification with [MANUAL INPUT REQUIRED: role minimum from the RFP annex].
- Term or abbreviation not in the RFP: delete it, or tag it [OUTSIDE RFP: the item; verify].
- A list copied only partly from the RFP: add the missing items in the RFP's own words.
- Clause number that is not in the RFP SUMMARY: replace it with the clause or page the RFP SUMMARY shows for that topic, or remove it.
- Text saying something was already submitted, requested or verified: rewrite it as a future action.
- Issues marked [REVIEW] come from a reviewer and quote the draft. Fix only the quoted text and its sentence:
  * an untagged specific (tool, standard, method, equipment, seal, document or goods type, place): wrap it in [PROPOSED: the item; team to confirm] or delete it;
  * a number used for a different event than in the RFP SUMMARY: use the RFP's wording for that event, or remove the number;
  * a heading topic with no procedure: add one or two sentences built only from the RFP SUMMARY (cite its clause), or a [PROPOSED: ...; team to confirm] tag;
  * a list of outside items in the INTERNAL NOTES that does not match the draft: delete the items that are not in the draft and add those that are tagged.
  * the reviewer only saw the RFP SUMMARY. When an issue shows "RFP TEXT CLOSEST TO THIS QUOTE" and that text states
    the item, the item is NOT outside the RFP: keep it, reword it in the RFP's words if needed and cite that page.
    Tag or delete only the parts that the RFP text does not state.
  Never add places, numbers, tools, standards or names that are not in the RFP SUMMARY unless inside a [PROPOSED: ...] tag. If a reviewer's suggestion would need such facts, use a tag instead.

ISSUES TO FIX:
<<ISSUES>>

RFP SUMMARY:
<<SUMMARY>>

CURRENT DRAFT:
<<DRAFT>>"""


P6 = """You are fixing specific issues in an RFP summary. Do NOT rewrite it. Output ONLY a list of small edits, in exactly this format, one block per edit, with nothing before, between or after the blocks:

<<<FIND
text copied character-for-character from the summary (one line or a few lines; it must occur exactly once)
>>>REPLACE
the corrected text
<<<END

Rules:
- Delete or reword anything that is not stated in the RFP TEXT (to delete, leave the REPLACE part empty).
- Never add outside knowledge. Fix numbers only by using the RFP TEXT.
- If a clarification question depends on a term that is not in the RFP TEXT, delete the whole question.
- Write symbols as characters, never LaTeX.
- Make the smallest change that fixes each issue and touch nothing else.

ISSUES TO FIX:
<<ISSUES>>

RFP TEXT:
<<RFP>>

CURRENT SUMMARY:
<<SUMMARY>>"""


P7 = """You are fixing specific issues in an INTERNAL working document (clarification questions and a compliance matrix). Do NOT rewrite it. Output ONLY a list of small edits, in exactly this format, one block per edit, with nothing before, between or after the blocks:

<<<FIND
text copied character-for-character from the document (one line or a few lines; it must occur exactly once)
>>>REPLACE
the corrected text
<<<END

Rules:
- Replace each listed term with the RFP SUMMARY's own words, or delete it. To delete, leave the REPLACE part empty.
- If a whole question depends on such a term, delete the question.
- Never add outside knowledge. Make the smallest change and touch nothing else.

ISSUES TO FIX:
<<ISSUES>>

RFP SUMMARY:
<<SUMMARY>>

CURRENT DOCUMENT:
<<DOC>>"""


def fill(template, **kw):
    for k, v in kw.items():
        template = template.replace(f"<<{k}>>", v)
    return template


# ---------------------------------------------------------------- RFP loading
def parse_pages(spec, n):
    pages = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            pages.update(range(int(a), int(b) + 1))
        else:
            pages.add(int(part))
    bad = [p for p in pages if p < 1 or p > n]
    if bad:
        sys.exit(f"--pages has page numbers outside 1-{n}: {sorted(bad)}")
    return sorted(pages)


def load_rfp(path, pages_spec, allow_large, auto_pages=True):
    p = Path(path)
    if p.suffix.lower() == ".pdf":
        try:
            import pymupdf
        except ImportError:
            import fitz as pymupdf
        doc = pymupdf.open(str(p))
        n = len(doc)
        pages = parse_pages(pages_spec, n) if pages_spec else list(range(1, n + 1))
        if pages_spec and auto_pages:
            extra = suggest_key_pages(doc, pages)
            if extra:
                print("  Key pages you did not select were added automatically (use --no-auto-pages to stop this):")
                for pg, why in extra:
                    print(f"    page {pg}: {', '.join(why)}")
                pages = sorted(set(pages) | {pg for pg, _ in extra})
        chunks = []
        for i in pages:
            chunks.append(f"[PDF page {i}]\n" + doc[i - 1].get_text())
        text = "\n\n".join(chunks)
        print(f"PDF: {n} pages in file, reading {len(pages)} pages = {len(text):,} characters (~{len(text) // 4:,} tokens).")
        if len(text.replace("[PDF page", "").strip()) < 200:
            sys.exit("Almost no text found. This PDF may be a scan (needs OCR) or the page numbers are wrong.")
    else:
        text = p.read_text(encoding="utf-8", errors="replace")
    if len(text) > MAX_RFP_CHARS and not allow_large:
        sys.exit(f"RFP text is {len(text):,} characters, which is too large for a free-tier run. "
                 f"Use --pages to read only the important pages, or add --allow-large.")
    return text


# ---------------------------------------------------------------- extra checks: role minimums and outside terms
NUM_WORDS = {1: "one", 2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven", 8: "eight", 9: "nine",
             10: "ten", 12: "twelve", 15: "fifteen", 20: "twenty"}
ROLES = {
    "Audit Manager": r"Audit Manager",
    "Customs / Indirect-Tax Specialist": r"Customs(?:\s*(?:or|/)\s*)Indirect|Indirect[- ]Tax Specialist",
    "Forensic / Data Analytics Specialist": r"Forensic(?:\s*(?:or|/)\s*)Data",
    "Inventory / Logistics Specialist": r"Inventory(?:\s*(?:and|/|&)\s*)Logistics",
    "Engagement Quality Reviewer": r"Quality Reviewer",
    "Engagement Partner": r"Engagement Partner",
}
ANY_ROLE = re.compile("|".join(f"(?:{pat})" for pat in ROLES.values()), re.I)
IGNORE_ACRONYMS = {"PDF", "PKR", "USD", "CVS", "CNIC", "TBD", "INTERNAL", "NOTES", "MANUAL", "INPUT", "REQUIRED", "PROPOSED",
                   "OUTSIDE", "REMOVE", "BEFORE", "SUBMISSION", "TECHNICAL", "COMMERCIAL", "PROPOSAL", "FOCUS", "AND", "NOT",
                   "THE", "FOR", "ALL", "LOT", "NIL", "YES", "TOR", "RFP"}


def role_year_supported(ground, role_pat, n):
    """True if the RFP text says N years for THIS role (the years must appear before the next role name)."""
    words = r"(?:%d%s)" % (n, ("|" + NUM_WORDS[n]) if n in NUM_WORDS else "")
    pat = re.compile(rf"\b{words}\s*(?:\(\d+\))?\+?\s*(?:years?|yrs?)\b", re.I)
    for m in re.finditer(role_pat, ground, re.I):
        rest = ground[m.end(): m.end() + 260]
        nxt = ANY_ROLE.search(rest)
        if pat.search(rest[: nxt.start()] if nxt else rest):
            return True
    return False


def check_roles(body, ground):
    """Finds role rows whose 'N years' minimum is not stated for that role in the RFP text. Returns [(role, years)]."""
    flagged = []
    for line in body.splitlines():
        head = line.lstrip(" |*-#\t")[:90]
        for role, role_pat in ROLES.items():
            if re.match(rf"(?:{role_pat})", head, re.I):
                plain = re.sub(VALID_TAG, "", line)   # years inside a [MANUAL INPUT REQUIRED: ...] request are not claims
                m = re.search(r"(\d+)\s*\+?\s*(?:years?|yrs?)\b", plain, re.I)
                if m and not role_year_supported(ground, role_pat, int(m.group(1))):
                    flagged.append((role, int(m.group(1))))
                break
    return flagged


ID_LIKE = re.compile(r"(?:D|TP|FP|R|Q|P|S|C|L?OT|CAT|ITB|BDS|TOR|GCC|SCC|PDS)\d{0,3}")


def outside_acronyms(text, ground):
    """Capitalised abbreviations (e.g. SRB, CDR, L1) in text that never appear in the RFP text (possible outside knowledge).
    Plurals count as found (SROs = SRO); ordinary words written in capitals (MODEL) are ignored."""
    clean = re.sub(r"\[(?:MANUAL INPUT REQUIRED|PROPOSED|OUTSIDE RFP)[^\]]*\]", "", text)
    clean = re.sub(r"(?s)```.*?```", " ", clean)   # ASCII diagrams
    ground_acr = set(re.findall(r"\b[A-Z][A-Z0-9]{1,6}(?=s?\b)", ground))
    lower_words = {w.lower() for w in re.findall(r"\b[A-Za-z][a-z]{2,6}\b", ground + " " + clean)}  # ordinary words (not ALL CAPS)
    found = set(re.findall(r"\b(?=[A-Z0-9]*[A-Z])[A-Z][A-Z0-9]{1,6}(?=s?\b)", clean))
    words = [w for w in re.findall(r"[A-Za-z]+", ground) if w.lower() not in ("of", "and", "the", "for", "in")]
    initials = set()   # 'Customs General Orders' -> CGO, so the AI's own short form of an RFP name is not flagged
    for i in range(len(words)):
        if words[i][0].isupper():
            for n in (2, 3, 4, 5):
                chunk = words[i:i + n]
                if len(chunk) == n and all(w[0].isupper() for w in chunk):
                    initials.add("".join(w[0] for w in chunk))
    return sorted(a for a in found if a not in ground_acr and a not in IGNORE_ACRONYMS and a.lower() not in lower_words
                  and a not in initials and not ID_LIKE.fullmatch(a) and not (len(a) == 2 and a.isalpha()))


# ---------------------------------------------------------------- rule checker (no AI)
VALID_TAG = r"\[(?:MANUAL INPUT REQUIRED|PROPOSED|OUTSIDE RFP)\b[^\]]*\]"
INTERNAL_RE = re.compile(r"(?im)^\s{0,3}#{1,4}\s*(?:\d+[.)]\s*)?INTERNAL NOTES\b")
BANNED_PHRASES = ["world-class", "industry-leading", "best-in-class", "unparalleled", "cutting-edge",
                  "seamless", "mathematically indisputable", "state-of-the-art", "second to none"]
CAPABILITY_PATTERNS = [
    r"\bour (?:firm|team|practice|experts)\s+(?:has|have|maintains?|possess(?:es)?|boasts?)\b",
    r"\bproven track record\b", r"\bextensive (?:experience|expertise)\b", r"\bstrictly fulfil",
    r"\b(?:fully|completely) (?:meets?|complies|compliant|satisfies)\b", r"\bwe (?:have|possess) (?:extensive|vast|proven)\b",
    r"\b(?:is|are) (?:structured|designed|prepared|staffed) in (?:exact|full|strict|complete) (?:accordance|compliance)\b",
    r"\bverified (?:documentary )?evidence (?:is|are) (?:provided|attached|enclosed)\b",
]
# sentences saying that something has already been done (nobody has submitted, requested or verified anything yet)
DONE_RE = re.compile(r"\b(?:clarifications?|questions?|requests?|queries|letters?|forms?|declarations?|evidence|documents?)\s+"
                     r"(?:was|were|has been|have been)\s+(?:already\s+)?(?:submitted|requested|sent|raised|filed|verified|confirmed|obtained|signed)\b", re.I)
# a label followed by clause numbers: "TOR 4.2, 4.3", "Section 6.2", "PDS Item 20", "Clause 8"
CITE_RE = re.compile(r"\b(TOR|ITB|BDS|PDS|GCC|SCC|Section|Clause|Item|Para(?:graph)?|Article|Rule|Sections|Clauses|Items)"
                     r"((?:\s*(?:,|and|&|\u2013|-|/)?\s*\d+(?:\.\d+)*)+)")
TONE_PATTERNS = [r"\bfaces? critical\b", r"\bhas failed\b", r"\bis failing\b", r"\bcritical exposure\b",
                 r"\bpoor(?:ly)? (?:control|governance)"]
QTY_RE = re.compile(r"(?<![\w.])(\d[\d,]*(?:\.\d+)?)\s*[-\u2013]?\s*"
                    r"(%|percent|calendar days?|working days?|days?|weeks?|months?|years?|yrs?|hours?|person-months?)\b", re.I)
PKR_RE = re.compile(r"(?:PKR|Rs\.?)\s*([\d,]{4,}(?:\.\d+)?|\d+(?:\.\d+)?\s*(?:million|billion))", re.I)
SECTION_RE = re.compile(r"\b(?:Section|Sec\.)\s*(\d+[A-Za-z]?)", re.I)


def unknown_clause_numbers(text, ground):
    """Dotted clause numbers (4.2, 6.2.1) cited after a label that appear nowhere in the RFP text or summary.
    Only dotted numbers are checked: plain numbers such as 'Item 20' are too common to test this way."""
    bad = {}
    for m in CITE_RE.finditer(text):
        line = line_of(text, m.start())
        if re.search(r"\[OUTSIDE RFP", line):
            continue
        for num in re.findall(r"\d+(?:\.\d+)+", m.group(2)):
            if not re.search(rf"(?<![\d.]){re.escape(num)}(?![\d]|\.\d)", ground):
                bad.setdefault(f"{m.group(1)} {num}", line[:100])
    return bad


_STOP = {"and", "the", "for", "with", "of", "to", "in", "on", "a", "an", "or", "by", "our", "its", "their", "plan",
         "procedures", "procedure", "approach", "component", "criterion", "sub", "relevant", "independent",
         # abstract heading words that a section can cover without repeating them
         "understanding", "assignment", "criteria", "section", "assessment", "management", "general", "overall", "specific", "work"}
# a heading word also counts as covered by these related word stems
_RELATED = {"legal": ("law", "act,", "act ", "statut", "regulat", "rules"), "safety": ("safe", "hazard", "injur", "ppe"),
            "security": ("secur", "encrypt", "access", "protect"), "sampling": ("sample",), "analytics": ("analy",)}


def heading_gaps(body):
    """Methodology sub-sections whose heading names a topic that the text under the heading never mentions.
    Returns [(heading, [missing topics])]. A topic counts as covered if any of its main words (first 5 letters) appears."""
    out = []
    parts = re.split(r"(?m)^(#{3,6}[^\n]*)$", body)
    for i in range(1, len(parts) - 1, 2):
        head = re.sub(r"^#+\s*", "", parts[i]).strip()
        text = parts[i + 1].lower()
        if len(text.split()) < 40:          # short blocks (cover lines, tables only) are not judged
            continue
        title = head.split(":", 1)[1] if ":" in head else head
        title = re.sub(r"(?i)^\s*(?:sub-?section|section|component|criterion|part|item|step|stage)?\s*"
                       r"\(?[a-z0-9]{1,3}\)?[.):\-\u2013]?\s+", "", title.strip())
        topics = [t.strip(" *.") for t in re.split(r",|;|\band\b|&|/", title) if t.strip(" *.")]
        if len(topics) < 3:                 # only headings that promise a list of topics
            continue
        missing = []
        for t in topics:
            words = [w for w in re.findall(r"[a-z]{4,}", t.lower()) if w not in _STOP]
            nums = re.findall(r"\d+", t)
            if nums and any(re.search(rf"(?<!\d){n}(?!\d)", text) for n in nums):
                continue                    # "90-Day Delivery" is covered when the text talks about the 90 days
            if words and not any(w[:5] in text or any(r in text for r in _RELATED.get(w, ())) for w in words):
                missing.append(t)
        if missing:
            out.append((head[:90], missing))
    return out


def outside_list_gaps(notes, body):
    """Items in the INTERNAL NOTES list of things 'from outside the RFP' that do not appear in the client text."""
    m = re.search(r"(?im)^#{2,5}[^\n]*outside[^\n]*$", notes)
    if not m:
        return []
    nxt = re.search(r"(?m)^#{2,5}\s", notes[m.end():])
    block = notes[m.end(): m.end() + (nxt.start() if nxt else len(notes))]
    low = body.lower()
    bad = []
    for line in block.splitlines():
        item = re.sub(r"^\s*(?:[-*+]|\d+[.)])\s*", "", line).strip()
        if not item or item == line.strip() and not re.match(r"^\s*(?:[-*+]|\d+[.)])", line):
            continue
        words = [w for w in re.findall(r"[a-z][a-z'-]{4,}", item.lower()) if w not in _STOP]
        if len(words) >= 2 and sum(w[:6] in low for w in words) / len(words) < 0.5:
            bad.append(item[:80])
    return bad


def split_draft(draft):
    m = INTERNAL_RE.search(draft)
    if not m:
        return draft, "", False
    return draft[:m.start()], draft[m.start():], True


def numbers_in(text):
    nums = set()
    for x in re.findall(r"(?<![\w.])\d+(?:\.\d+)?(?![\w])", text.replace(",", "")):
        try:
            nums.add(float(x))
        except ValueError:
            pass
    return nums


def line_of(text, pos):
    s = text.rfind("\n", 0, pos) + 1
    e = text.find("\n", pos)
    return text[s:(e if e != -1 else len(text))].strip()


def lint_draft(draft, rfp_text, summary, team_names, client_names):
    """Returns a list of (severity, check, message). severity: CRITICAL (corrupted document), FAIL or WARN."""
    issues = []
    body, notes, has_notes = split_draft(draft)
    ground = rfp_text + "\n" + summary
    ground_nums = numbers_in(ground)
    body_low = body.lower()

    def add(sev, check, msg):
        issues.append((sev, check, msg))

    # structure
    if not has_notes:
        add("CRITICAL", "internal-notes", "No 'INTERNAL NOTES (remove before submission)' heading found.")
    for needed in ["executive summary", "understanding", "approach", "scope", "deliverable", "timeline", "commercial"]:
        if needed not in body_low:
            add("FAIL", "sections", f"Required section missing: '{needed}'.")
    words = len(body.split())
    if words < 1500:
        add("WARN", "length", f"Client-facing text is only {words} words; methodology may be too thin.")
    elif words > 5500:
        add("WARN", "length", f"Client-facing text is {words} words (target about 3,500); long drafts are hard to review and to repair.")
    if has_notes and len(notes.split()) > 1300:
        add("WARN", "length", f"INTERNAL NOTES is {len(notes.split())} words (target 900 or less).")

    # corruption: repeated sections or a cut-off ending
    nums = [h for h in re.findall(r"(?m)^##\s*(\d+)\.", draft)]
    dup = sorted({n for n in nums if nums.count(n) > 1}, key=int)
    if dup:
        add("CRITICAL", "duplicated-sections", f"Section number(s) {dup} appear more than once: the document may contain repeated text.")
    tail = [l for l in draft.strip().splitlines() if l.strip()]
    if tail and tail[-1].lstrip().startswith("|") and not tail[-1].rstrip().endswith("|"):
        add("CRITICAL", "truncated", f"The draft ends in the middle of a table row: '{tail[-1][:70]}'.")

    # people and database records must stay out of client-facing text
    for name in team_names:
        if name and name.lower() in body_low:
            add("FAIL", "named-people", f"Staff name '{name}' appears in client-facing text.")
    for cn in client_names:
        if cn and cn.lower() in body_low:
            add("FAIL", "db-client-names", f"Database client '{cn}' appears in client-facing text (records belong in INTERNAL NOTES).")

    # unchecked boxes only
    ticked = re.findall(r"\[[xX]\]", draft)
    if ticked:
        first = line_of(draft, re.search(r"\[[xX]\]", draft).start())[:80]
        add("FAIL", "ticked-box", f"{len(ticked)} checklist item(s) are marked done with [x] (e.g. '{first}'). Change every [x] to [ ].")
    if has_notes and len(re.findall(r"\[ \]", notes)) < 3:
        add("WARN", "checklist", "INTERNAL NOTES has fewer than 3 unchecked '[ ]' checklist items.")

    # capability claims, hype and tone
    for pat in CAPABILITY_PATTERNS:
        for m in re.finditer(pat, body, re.I):
            add("FAIL", "capability-claim", f"Capability assertion: '{line_of(body, m.start())[:110]}'.")
    for ph in BANNED_PHRASES:
        if ph in body_low:
            add("WARN", "hype", f"Marketing phrase '{ph}' used.")
    for pat in TONE_PATTERNS:
        for m in re.finditer(pat, body, re.I):
            add("WARN", "tone", f"Wording may imply a failing by the client: '{line_of(body, m.start())[:110]}'.")

    # placeholders
    old_style = re.findall(r"\[(?:TO CONFIRM|TBD)[^\]]*\]|\bTBD\b", draft)
    if old_style:
        add("WARN", "placeholder-form", f"{len(old_style)} old-style placeholder(s) such as '{old_style[0][:40]}'. Rewrite each as [MANUAL INPUT REQUIRED: ...].")
    proposed = len(re.findall(r"\[PROPOSED\b", draft))
    if proposed > 12:
        add("WARN", "speculation", f"{proposed} [PROPOSED] tags: too many unconfirmed operational specifics.")

    # money
    for m in PKR_RE.finditer(body):
        raw = m.group(1).lower()
        mult = 1e6 if "million" in raw else 1e9 if "billion" in raw else 1
        val = float(re.sub(r"[^\d.]", "", raw) or 0) * mult
        if val and val not in ground_nums and not re.search(r"\[(?:PROPOSED|OUTSIDE RFP)", line_of(body, m.start())):
            add("FAIL", "fee-leak", f"Amount not found in the RFP appears in client-facing text: '{m.group(0)}'.")

    # quantities with units must be traceable to the RFP
    for m in QTY_RE.finditer(body):
        val = float(m.group(1).replace(",", ""))
        line = line_of(body, m.start())
        if val <= 2 or re.search(r"\[(?:PROPOSED|MANUAL|OUTSIDE)", line):
            continue
        if not any((val + d) in ground_nums for d in (0, -1, 1)):
            add("WARN", "number-not-in-rfp", f"'{m.group(0).strip()}' not found in the RFP text/summary: '{line[:100]}'.")

    # clause numbers must exist in the RFP (the AI sometimes builds numbers such as "Section 6.2" itself)
    for cite, line in unknown_clause_numbers(body, ground).items():
        add("FAIL", "unknown-clause", f"'{cite}' does not appear anywhere in the RFP text/summary: '{line}'. "
                                      f"Use the clause the RFP SUMMARY shows for this topic, or remove the number.")
    # statutory citations must come from the RFP
    seen = set()
    for m in SECTION_RE.finditer(body):
        num = m.group(1)
        if num in seen:
            continue
        seen.add(num)
        in_rfp = re.search(rf"(?i)\b(?:Section|Sec\.?)\s*{re.escape(num)}\b", ground)
        if not in_rfp and not re.search(r"\[OUTSIDE RFP", line_of(body, m.start())):
            add("FAIL", "outside-citation", f"'Section {num}' is not in the RFP; tag [OUTSIDE RFP: verify] or remove: '{line_of(body, m.start())[:100]}'.")

    # deliverables and stage consistency
    ids = sorted(set(re.findall(r"\bD\d{1,2}\b", summary)), key=lambda x: int(x[1:]))
    for d in ids:
        if not re.search(rf"\b{d}\b", body):
            add("FAIL", "deliverable-missing", f"Deliverable {d} from the RFP summary is missing in the client-facing text.")
    rows = {}
    for line in body.splitlines():  # only rows of the deliverables table: first cell is the deliverable ID
        mrow = re.match(r"\s*\|\s*\**\s*(D\d{1,2})\b", line)
        if mrow:
            st = frozenset(re.findall(r"\bStage\s*(\d+)", line))
            if st:
                rows.setdefault(mrow.group(1), []).append(st)
    for d, sets in rows.items():
        if len(set(sets)) > 1:
            add("FAIL", "stage-mapping", f"{d} has several deliverable-table rows with different stages.")
    titles = {}
    for m in re.finditer(r"\bStage\s*(\d+)\s*[:\u2013-]\s*([A-Za-z][^|\n*]{3,60})", body):
        key = " ".join(re.sub(r"[^a-z ]", "", m.group(2).lower()).split()[:2])
        titles.setdefault(m.group(1), set()).add(key)
    for n, ts in titles.items():
        if len(ts) > 1:
            add("WARN", "stage-names", f"Stage {n} is named differently in different places: {sorted(ts)[:3]}.")
    if re.search(r"\bStage\s*\d", body) and re.search(r"\bPhase\s*\d", body):
        add("WARN", "stage-vs-phase", "Both 'Stage' and 'Phase' are used; keep one model.")

    # role minimums must be stated in the RFP, not remembered by the AI
    for role, yrs in check_roles(body, ground):
        add("FAIL", "role-minimum", f"{role}: '{yrs} years' is not stated for this role in the RFP text/summary given to the AI. "
                                     f"Check the RFP annex, or write [MANUAL INPUT REQUIRED: role minimum from the RFP annex].")
    odd = outside_acronyms(body, ground)
    if odd:
        add("WARN", "outside-terms", f"Terms not found anywhere in the RFP text given to the AI (outside knowledge, or in pages you did not include): {', '.join(odd[:12])}.")

    # every topic promised in a methodology heading must be addressed under it
    for head, missing in heading_gaps(body):
        add("WARN", "heading-not-covered", f"Heading '{head}' names {', '.join(missing)} but the text under it never addresses "
                                           f"{'it' if len(missing) == 1 else 'them'}. Add a concrete procedure.")

    # internal notes honesty
    for m in DONE_RE.finditer(draft):
        add("FAIL", "claimed-action", f"Says something was already done, which nobody has done yet: '{line_of(draft, m.start())[:110]}'. "
                                      f"Write it as a future action.")
    for item in outside_list_gaps(notes, body) if has_notes else []:
        add("WARN", "outside-list", f"INTERNAL NOTES lists '{item}' as an outside item, but it does not appear in the client text.")
    if has_notes and "comparab" not in notes.lower():
        add("WARN", "pricing-comparability", "INTERNAL NOTES does not state whether database pricing is comparable.")
    return issues


def group_issues(issues):
    groups = {}
    for sev, check, msg in issues:
        g = groups.setdefault((sev, check), {})
        g[msg] = g.get(msg, 0) + 1
    return groups


def lint_score(issues):
    """100 minus: 20 per critical check, 6 per failing check, 2 per warning check (+1 per extra occurrence, max +4).
    Returns (score, failing_check_count including critical, warning_check_count)."""
    penalty = fails = warns = 0
    base = {"CRITICAL": 20, "FAIL": 6, "WARN": 2}
    for (sev, _), msgs in group_issues(issues).items():
        n = sum(msgs.values())
        penalty += base[sev] + min(n - 1, 4)
        if sev == "WARN":
            warns += 1
        else:
            fails += 1
    return max(0, 100 - penalty), fails, warns


def issue_lines(issues, limit=40):
    lines = []
    for (sev, check), msgs in group_issues(issues).items():
        for msg, n in msgs.items():
            lines.append(f"- [{sev}][{check}] {msg}" + (f" (x{n})" if n > 1 else ""))
    return "\n".join(lines[:limit])


def render_lint(issues, title):
    score, fails, warns = lint_score(issues)
    lines = [f"# {title}", "",
             f"Rule compliance score: **{score}/100**  |  failing checks: {fails}  |  warning checks: {warns}",
             "(Each CRITICAL check costs 20, each FAIL 6, each WARN 2, plus 1 per extra occurrence up to 4.)",
             "This check is automatic and uses no AI. It catches rule violations; it cannot judge writing quality.", ""]
    if not issues:
        lines.append("No violations found.")
    for sev in ("CRITICAL", "FAIL", "WARN"):
        block = [(c, msgs) for (s_, c), msgs in group_issues(issues).items() if s_ == sev]
        if block:
            lines.append(f"## {sev}")
            for c, msgs in block:
                for msg, n in msgs.items():
                    lines.append(f"- [{c}] {msg}" + (f" (x{n})" if n > 1 else ""))
            lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------- summary checks (no AI)
SUMMARY_SECTIONS = [("client details", r"client"), ("scope", r"scope"), ("deliverables", r"deliverable"),
                    ("timeline and deadlines", r"timeline|deadline"), ("mandatory requirements", r"mandatory|eligib"),
                    ("evaluation criteria", r"evaluation"), ("budget, securities and payments", r"budget|payment|security"),
                    ("risks and unclear points", r"risk|clarification|ambigu")]
SUMMARY_TOPICS_WARN = [("key personnel minimums", r"personnel|key expert|qualification"),
                       ("inconsistencies inside the RFP", r"inconsisten|discrepan|contradict|prevail"),
                       ("required proposal forms or documents", r"\bforms?\b|\bannex|\bschedule")]


LATEX_RE = re.compile(r"\$[^$\n]{1,40}\$")
LATEX_MAP = {r"\geq": "\u2265", r"\ge": "\u2265", r"\leq": "\u2264", r"\le": "\u2264", r"\times": "\u00d7",
             r"\approx": "\u2248", r"\%": "%", r"\rightarrow": "\u2192", r"\to": "\u2192"}


def fix_latex(text):
    r"""$\ge$ -> ≥, $L_1$ -> L1, $180 + 28 = 208$ -> 180 + 28 = 208. Plain amounts such as '$5' are left alone."""
    def one(m):
        inner = m.group(0)[1:-1]
        if not re.search(r"\\|_|\^|[=+]", inner):
            return m.group(0)
        for k in sorted(LATEX_MAP, key=len, reverse=True):
            inner = inner.replace(k, LATEX_MAP[k])
        inner = re.sub(r"\\[a-zA-Z]+", "", inner)
        return re.sub(r"[_^{}]", "", inner).strip()
    return LATEX_RE.sub(one, text)


def auto_fix_summary(text):
    """Mechanical clean-up: line endings and LaTeX symbols."""
    return fix_latex(text.replace("\r\n", "\n"))


def pct_supported(num_str, rfp_text):
    n = float(num_str)
    for f in {num_str, f"{n:g}", f"{n:.1f}", f"{n:.2f}"}:
        if re.search(rf"(?<![\d.]){re.escape(f)}\s*(?:%|per ?cent|percent)", rfp_text, re.I):
            return True
    if n == int(n) and int(n) in NUM_WORDS:
        if re.search(rf"\b{NUM_WORDS[int(n)]}\s*(?:\(\d+\))?\s*(?:%|per ?cent|percent)", rfp_text, re.I):
            return True
    return False


def marks_table_rows(summary):
    """Evaluation table rows as [(category number, max marks)]. Finds the 'Max' column from the table header."""
    rows, idx = [], None
    for line in summary.splitlines():
        if not line.strip().startswith("|"):
            if not line.strip():
                idx = None
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        first = re.fullmatch(r"\**(?:Cat\s*)?([1-9])\**", cells[0]) if cells else None
        if not first and any("max" in c.lower() for c in cells):
            idx = next(i for i, c in enumerate(cells) if "max" in c.lower())
            continue
        if first and idx is not None and idx < len(cells):   # only tables whose header has a 'Max' column
            m = re.match(r"\**\s*(\d+(?:\.\d+)?)", cells[idx])
            if m:
                rows.append((int(first.group(1)), float(m.group(1))))
    return rows


def tree_mismatches(summary):
    """For ASCII trees such as '|-- Group (40 Marks)' with children '(10 M)': groups whose children do not add up."""
    nodes = []
    for line in summary.splitlines():
        m = re.match(r"^([\u2502 ]*)[\u251c\u2514]\u2500\u2500\s.*?\((\d+(?:\.\d+)?)\s*M(?:arks?)?\)", line)
        if m:
            nodes.append((len(m.group(1)) // 4, float(m.group(2)), line.strip()))
    bad = []
    for i, (d, v, txt) in enumerate(nodes):
        kids = []
        for d2, v2, _ in nodes[i + 1:]:
            if d2 <= d:
                break
            if d2 == d + 1:
                kids.append(v2)
        if kids and abs(sum(kids) - v) > 0.01:
            bad.append((txt[:60], v, sum(kids)))
    return bad


def lint_summary(summary, rfp_text):
    """Checks an RFP summary against the RFP text itself. Returns a list of (severity, check, message)."""
    issues = []

    def add(sev, check, msg):
        issues.append((sev, check, msg))

    low = summary.lower()
    for name, pat in SUMMARY_SECTIONS:
        if not re.search(pat, low):
            add("FAIL", "sections", f"The summary does not seem to cover: {name}.")
    for name, pat in SUMMARY_TOPICS_WARN:
        if not re.search(pat, summary, re.I):
            add("WARN", "topic-missing", f"The summary does not seem to cover: {name}.")
    if len(summary.split()) < 600:
        add("WARN", "length", f"The summary is only {len(summary.split())} words; it may be missing detail.")
    if LATEX_RE.search(summary):
        add("WARN", "latex", "LaTeX such as $...$ remains; write plain characters.")

    # outside knowledge is a FAIL in the summary: everything downstream (draft, questions) is built on it
    for a in outside_acronyms(summary, rfp_text):
        m = re.search(rf"\b{re.escape(a)}(?=s?\b)", summary)
        add("FAIL", "outside-terms", f"'{a}' does not appear anywhere in the RFP text given to the AI: "
                                     f"'{line_of(summary, m.start())[:100] if m else ''}'. Write it out in the RFP's own words, "
                                     f"or delete it (and any question built on it) if the RFP does not mention it.")
    for m in re.finditer(r"(?<![\w.])(\d+(?:\.\d+)?)\s*%", summary):
        if not pct_supported(m.group(1), rfp_text):
            add("WARN", "percent-not-in-rfp", f"'{m.group(0).strip()}' is not stated in the RFP text: '{line_of(summary, m.start())[:100]}'.")
    rfp_nums = numbers_in(rfp_text)
    for m in PKR_RE.finditer(summary):
        raw = m.group(1).lower()
        mult = 1e6 if "million" in raw else 1e9 if "billion" in raw else 1
        val = float(re.sub(r"[^\d.]", "", raw) or 0) * mult
        if val and val not in rfp_nums:
            add("FAIL", "amount-not-in-rfp", f"Amount '{m.group(0)}' is not in the RFP text.")

    rows = marks_table_rows(summary)
    if len(rows) >= 5:
        total = sum(v for _, v in rows)
        if abs(total - 100) > 0.01:
            add("FAIL", "marks-total", f"The evaluation table's category marks add up to {total:g}, not 100.")
    for txt, stated, actual in tree_mismatches(summary):
        add("FAIL", "marks-tree", f"Group total does not match its parts ({stated:g} stated, {actual:g} actual): '{txt}'.")
    for role, yrs in check_roles(summary, rfp_text):
        add("FAIL", "role-minimum", f"{role}: '{yrs} years' is not stated for this role in the RFP text.")
    return issues


# ---------------------------------------------------------------- partly copied lists (no AI, not scored)
_LEAD = re.compile(r"^(?:\(?[a-h]\)\s*|verify|assess|review|examine|identify|reconcile|test|applicable|all|other|the|and|or|of)\s+")


def _norm_list(text):
    return re.sub(r"\s+", " ", text.replace("-\n", "-")).lower()


def rfp_lists(rfp_text, min_items=6):
    """Comma-separated lists in the RFP with at least min_items short items, e.g. the duties and levies in TOR 4.1."""
    out = []
    for sent in re.split(r"(?<=[.;:])\s", _norm_list(rfp_text)):
        if sent.count(",") < min_items - 2:
            continue
        items = []
        for part in re.split(r",\s*|\s+(?:and|or)\s+", sent):
            item = part.strip(" .;:()")
            for _ in range(3):
                item = _LEAD.sub("", item)
            if 2 < len(item) <= 40 and len(item.split()) <= 4 and not re.search(r"\d{2,}", item):
                items.append(item)
        if len(items) >= min_items:
            out.append(list(dict.fromkeys(items)))
    return out


def list_gaps(text, rfp_text, min_share=0.7):
    """RFP lists that `text` copies mostly but not fully. Returns [(missing items, the RFP list)]."""
    low = _norm_list(text)
    gaps = []
    for items in rfp_lists(rfp_text):
        have = [i for i in items if i in low]
        if len(have) >= min_share * len(items) and len(have) < len(items):
            gaps.append(([i for i in items if i not in low], items))
    return gaps


# ---------------------------------------------------------------- reviewer findings -> repair (no AI)
def _squash(t):
    t = t.replace("\u201c", '"').replace("\u201d", '"').replace("\u2019", "'").replace("\u2018", "'")
    return re.sub(r"\s+", " ", re.sub(r"[*_`]", "", t)).strip().lower()


_EV_STOP = {"which", "their", "there", "these", "those", "shall", "would", "should", "under", "within", "where", "being",
            "about", "after", "before", "other", "every", "against", "through", "during"}


def _stems(text):
    return {w[:5] for w in re.findall(r"[a-z]{5,}", text.lower()) if w not in _EV_STOP}


def rfp_evidence(quote, rfp_text, width=45):
    """The RFP passage (about 45 words) that shares the most words with a quote, with its PDF page, or '' if none
    shares enough. Used so the repair step can see whether a 'not in the RFP' finding is actually in the RFP."""
    want = _stems(quote)
    if len(want) < 3:
        return ""
    best, best_txt, best_pg = 0, "", "?"
    for chunk in re.split(r"(?=\[PDF page \d+\])", rfp_text):
        mp = re.match(r"\[PDF page (\d+)\]", chunk)
        words = chunk.split()
        for i in range(0, max(1, len(words) - width + 1), 10):
            win = " ".join(words[i:i + width])
            sc = len(want & _stems(win))
            if sc > best:
                best, best_txt, best_pg = sc, win, (mp.group(1) if mp else "?")
    if best < 3 or best < 0.4 * len(want):
        return ""
    return f"PDF page {best_pg}: \"{best_txt[:320]}\""


def review_findings(review, draft):
    """Numbered items of the review's 'VIOLATIONS FOUND' part whose quote really occurs in the draft.
    A finding without a quote that can be found in the draft is dropped (the reviewer may have misread).
    Returns (kept, dropped) as lists of one-line strings."""
    m = re.search(r"(?im)^[#*\s]*B[.)]?\s*[^\n]*VIOLATIONS[^\n]*$", review)
    if not m:
        return [], []
    rest = review[m.end():]
    nxt = re.search(r"(?im)^[#*\s]*C[.)]\s", rest)
    block = rest[: nxt.start()] if nxt else rest
    items = re.split(r"(?m)^\s*\d+[.)]\s+", block)[1:]
    flat = _squash(draft)
    kept, dropped = [], []
    for it in items:
        one = re.sub(r"\s+", " ", it).strip()
        quotes = [q for q in re.findall(r'["\u201c]([^"\u201d]{12,400})["\u201d]', it)]
        ok = False
        for q in quotes:
            q2 = _squash(q).strip(" .\u2026").replace("...", "\u2026")
            pieces = [x.strip() for x in re.split(r"\u2026|\\n", q2) if len(x.strip()) >= 12]
            if q2 and all(pc in flat for pc in (pieces or [q2])):
                ok = True
                break
        (kept if ok else dropped).append(one[:500])
    return kept, dropped


# ---------------------------------------------------------------- page suggestions (no AI)
def _shingles(text, k=5):
    words = re.sub(r"[^a-z0-9 ]+", " ", re.sub(r"(?i)page \d+ of \d+", " ", text.lower())).split()
    return {" ".join(words[i:i + k]) for i in range(max(0, len(words) - k + 1))}


def suggest_key_pages(doc, selected, max_pages=8):
    """Pages that you did NOT select but that hold key facts: role minimums, which-document-prevails clauses, marks.
    Copies of pages already selected are skipped. Returns [(page number, [reasons])]."""
    sel = set(selected)
    seen = [sh for sh in (_shingles(doc[i - 1].get_text()) for i in selected) if sh]
    found = []
    year_pat = re.compile(r"\b(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|twelve|fifteen|twenty)\s*(?:\(\d+\))?\+?\s*years?\b", re.I)
    for i in range(1, len(doc) + 1):
        if i in sel:
            continue
        raw = doc[i - 1].get_text()
        t = re.sub(r"\s+", " ", raw)
        reasons = []
        for m in ANY_ROLE.finditer(t):
            rest = t[m.end(): m.end() + 260]
            nxt = ANY_ROLE.search(rest)
            if year_pat.search(rest[: nxt.start()] if nxt else rest):
                reasons.append("role minimum qualifications")
                break
        if re.search(r"(?:PDS|data sheet|BDS|TOR|this document)[^.]{0,80}prevail", t, re.I):
            reasons.append("which document prevails")
        if re.search(r"Passing Marks|Technical Marks", t):
            reasons.append("evaluation marks")
        if not reasons:
            continue
        sh = _shingles(raw)
        if sh and any(len(sh & s2) / min(len(sh), len(s2)) >= 0.85 for s2 in seen):
            continue  # a copy of a page that is already selected (or already suggested)
        seen.append(sh)
        found.append((i, reasons))
    return found[:max_pages]


# ---------------------------------------------------------------- automatic fixes (no AI)
def auto_fix(draft):
    """Mechanical fixes that never need an AI: ticked boxes and old-style placeholders."""
    d = draft.replace("\r\n", "\n")
    d = re.sub(r"\[[xX]\]", "[ ]", d)
    d = re.sub(r"\[TO CONFIRM:?\s*([^\]]*)\]",
               lambda m: "[MANUAL INPUT REQUIRED: " + (m.group(1).strip() or "detail to be supplied") + "]", d)
    d = d.replace("[TBD]", "[MANUAL INPUT REQUIRED: detail to be supplied]")
    return fix_latex(d)


EDIT_RE = re.compile(r"<<<FIND\n(.*?)\n>>>REPLACE\n(.*?)\n?<<<END", re.S)
APPEND_RE = re.compile(r"<<<APPEND\n(.*?)\n?<<<END", re.S)


def apply_edits(draft, reply):
    """Applies FIND/REPLACE/APPEND blocks from the AI. A FIND text must occur exactly once. Returns (draft, applied, skipped)."""
    applied = skipped = 0
    for find, replace in EDIT_RE.findall(reply.replace("\r\n", "\n")):
        find = find.strip("\n")
        if find and draft.count(find) == 1:
            draft = draft.replace(find, replace.strip("\n"), 1)
            applied += 1
        elif find and draft.count(find.strip()) == 1:
            draft = draft.replace(find.strip(), replace.strip(), 1)
            applied += 1
        else:
            skipped += 1
    for (text,) in APPEND_RE.findall(reply.replace("\r\n", "\n")):
        if text.strip():
            draft = draft.rstrip() + "\n\n" + text.strip() + "\n"
            applied += 1
    return draft, applied, skipped


# ---------------------------------------------------------------- manual input tracker
def extract_manual_inputs(draft_text):
    tag_re = re.compile(r"\[(MANUAL INPUT REQUIRED|PROPOSED|OUTSIDE RFP):\s*([^\]]+)\]")
    found = {"MANUAL INPUT REQUIRED": [], "PROPOSED": [], "OUTSIDE RFP": []}
    for line in draft_text.replace("\r\n", "\n").splitlines():
        if re.search(r"\btagged\b", line, re.I):   # a sentence describing a tag, not a tag itself
            continue
        for kind, text in tag_re.findall(line):
            context = tag_re.sub("", line).strip(" |*-#>\t")[:110]
            found[kind].append((text.strip(), context))
    total = sum(len(v) for v in found.values())
    titles = {"MANUAL INPUT REQUIRED": "Manual inputs the team must supply",
              "PROPOSED": "Proposed specifics the team must confirm",
              "OUTSIDE RFP": "Items from outside the RFP to verify"}
    lines = ["# Manual Inputs Checklist (auto-extracted from the draft)\n"]
    if total == 0:
        lines.append("No tags found (or dry-run mode).\n")
        return 0, "\n".join(lines)
    for kind, items in found.items():
        unique = list(dict.fromkeys(items))
        lines.append(f"## {titles[kind]}: {len(unique)} unique ({len(items)} occurrences)\n")
        for i, (t, ctx) in enumerate(unique, 1):
            lines.append(f"{i}. [ ] {t}" + (f"  (where: {ctx})" if ctx else ""))
        lines.append("")
    return total, "\n".join(lines)


# ---------------------------------------------------------------- AI calls
_gemini = None
_groq = None
_lock = threading.Lock()


def estimate_tokens(text):
    return len(text) // 4


_thinking_disabled = False


def _gemini_once(messages, model):
    """messages: list of (role, text) with role 'user' or 'assistant'."""
    global _gemini, _thinking_disabled
    from google import genai
    from google.genai import types
    with _lock:
        if _gemini is None:
            _gemini = genai.Client(http_options=types.HttpOptions(timeout=TIMEOUT_SECONDS * 1000))  # reads GEMINI_API_KEY
    contents = [{"role": "user" if r == "user" else "model", "parts": [{"text": t}]} for r, t in messages]
    cfg = dict(temperature=TEMPERATURE, max_output_tokens=MAX_OUTPUT_TOKENS)
    if THINKING_LEVEL and not _thinking_disabled:
        cfg["thinking_config"] = types.ThinkingConfig(thinking_level=THINKING_LEVEL.upper())
    config = types.GenerateContentConfig(**cfg)
    try:
        if STREAM:  # data keeps flowing, which helps on connections that drop long silent requests
            parts, last = [], None
            for chunk in _gemini.models.generate_content_stream(model=model, contents=contents, config=config):
                if chunk.text:
                    parts.append(chunk.text)
                last = chunk
            text, resp = "".join(parts), last
        else:
            resp = _gemini.models.generate_content(model=model, contents=contents, config=config)
            text = resp.text or ""
    except Exception as e:
        if "thinking_config" in cfg and "thinking" in str(e).lower():
            _thinking_disabled = True
            print("  (this model does not accept the thinking setting; continuing without it)")
        raise
    if not text.strip():
        raise LLMError("empty response")
    truncated = False
    try:
        truncated = "MAX_TOKENS" in str(resp.candidates[0].finish_reason)
    except Exception:
        pass
    return text, truncated


def _groq_once(messages):
    global _groq
    from groq import Groq
    with _lock:
        if _groq is None:
            _groq = Groq()  # reads GROQ_API_KEY
    r = _groq.chat.completions.create(
        model=GROQ_MODEL, messages=[{"role": ro, "content": t} for ro, t in messages],
        temperature=TEMPERATURE, max_completion_tokens=min(MAX_OUTPUT_TOKENS, 8000))
    ch = r.choices[0]
    text = ch.message.content or ""
    if not text.strip():
        raise LLMError("empty response")
    return text, ch.finish_reason == "length"


CONTINUE_MSG = "Continue exactly from the last character of your previous answer. Do not repeat anything and do not start again."


def _complete(prompt, one_call):
    """Runs one_call and, if the answer was cut off, asks the model to continue as a real follow-up turn.
    If the model starts over instead of continuing, the repeated part is discarded (this protects against duplicated drafts)."""
    text, truncated = one_call([("user", prompt)])
    rounds = 0
    while truncated and rounds < 3:
        rounds += 1
        print("  Output was cut off; asking the model to continue...")
        more, truncated = one_call([("user", prompt), ("assistant", text), ("user", CONTINUE_MSG)])
        probe = more.strip()[:100]
        if len(probe) >= 40 and probe in text:
            print("  The model started over instead of continuing; keeping what was written so far.")
            break
        text += more
    return text


def ask_ai(prompt, provider=None, fast=False):
    """fast=True uses GEMINI_FAST_MODEL (if you set one) for light tasks such as questions and small edits."""
    provider = provider or DEFAULT_PROVIDER
    t0 = time.time()
    if provider == "groq":
        if estimate_tokens(prompt) > GROQ_MAX_PROMPT_TOKENS:
            print(f"  (prompt ~{estimate_tokens(prompt):,} tokens is too big for Groq's free tier; using Gemini for this step)")
        else:
            try:
                text = _complete(prompt, _groq_once)
                print(f"  [groq {GROQ_MODEL}] answered in {time.time() - t0:.0f}s")
                return text
            except Exception as e:
                print(f"  Groq failed ({str(e)[:80].replace(chr(10), ' ')}); using Gemini for this step")
    models = ([FAST_MODEL] if (fast and FAST_MODEL) else [MODEL]) + [m for m in FALLBACK_MODELS if m != (FAST_MODEL if (fast and FAST_MODEL) else MODEL)]
    hinted = False
    for attempt in range(8):
        model = models[attempt % len(models)]
        try:
            text = _complete(prompt, lambda msgs: _gemini_once(msgs, model))
            print(f"  [{model}] answered in {time.time() - t0:.0f}s")
            return text
        except Exception as e:
            err = str(e)
            short = err[:90].replace("\n", " ")
            # first try every other model straight away; only after a full round start waiting
            wait = 1 if attempt < len(models) - 1 else min(20 * (attempt - len(models) + 2), 90)
            print(f"  [{model}] failed: {short}...  Trying again in {wait}s (attempt {attempt + 1}/8). Please do not press Ctrl+C.")
            if not hinted and re.search(r"10053|10054|10060|connection|timed? ?out|ConnectError|ReadError", err, re.I):
                hinted = True
                print("  (This looks like a problem on your own PC or internet connection, not a Google overload. "
                      "Check VPN / antivirus / firewall, try a mobile hotspot, or set GEMINI_STREAM=1.)")
            time.sleep(wait)
    raise LLMError("AI call failed 8 times. Wait 10-15 minutes and run again, or check key / model names in AI Studio.")


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rfp", required=True, help="path to the RFP .txt or .pdf file")
    ap.add_argument("--service", required=True, help="exact service_name from the services table")
    ap.add_argument("--industry", required=True, help="client industry, e.g. Banking")
    ap.add_argument("--pages", default="", help='PDF pages to read, e.g. "4-5,17-31,85-93"')
    ap.add_argument("--focus", default="", help="what exactly you are bidding for, e.g. a lot or package")
    ap.add_argument("--name", default="", help="label added to the output folder name")
    ap.add_argument("--allow-large", action="store_true", help="skip the RFP size safety check")
    ap.add_argument("--dry-run", action="store_true", help="build prompts only, no AI call")
    ap.add_argument("--provider", default=DEFAULT_PROVIDER, choices=["gemini", "groq"], help="AI provider for drafting steps")
    ap.add_argument("--review-provider", default="", choices=["", "gemini", "groq"], help="provider for the review step")
    ap.add_argument("--max-fix-rounds", type=int, default=2, help="repair rounds after the rule checker (0 = off)")
    ap.add_argument("--sequential", action="store_true", help="run review and questions one after another")
    ap.add_argument("--summary-candidates", type=int, default=1, help="write the RFP summary N times and keep the best (default 1)")
    ap.add_argument("--no-review", action="store_true", help="skip the AI review step (saves one long AI call)")
    ap.add_argument("--no-review-repair", action="store_true",
                    help="do not send the reviewer's quoted violations to the repair step (review and questions then run in parallel)")
    ap.add_argument("--no-questions", action="store_true", help="skip the questions and compliance matrix step (saves one long AI call)")
    ap.add_argument("--reuse-summary", default="", help="path of an earlier 01_rfp_summary.md: skips the summary AI call (use the same --pages)")
    ap.add_argument("--no-auto-pages", action="store_true", help="do not add key PDF pages (role minimums, precedence clauses) automatically")
    a = ap.parse_args()
    t_start = time.time()

    rfp = load_rfp(a.rfp, a.pages, a.allow_large, not a.no_auto_pages)
    focus = a.focus.strip() or "Not specified"
    label = ("_" + a.name.strip().replace(" ", "_")) if a.name.strip() else ""
    out = Path("runs") / (datetime.now().strftime("run_%Y%m%d_%H%M") + label)
    out.mkdir(parents=True, exist_ok=True)
    (out / "00_rfp_text_used.txt").write_text(rfp, encoding="utf-8")
    review_provider = a.review_provider or a.provider

    def save(name, text):
        (out / name).write_text(text, encoding="utf-8")

    def step(step_label, prompt_name, prompt, result_name, provider=None, fast=False):
        print(step_label)
        save(prompt_name, prompt)
        result = "[DRY RUN: AI output would appear here]" if a.dry_run else ask_ai(prompt, provider or a.provider, fast)
        save(result_name, result)
        return result

    try:
        print("Reading database...")
        sections = clip(as_text(get_won_sections(a.service, a.industry)), MAX_SECTIONS_CHARS)
        pricing = get_pricing(a.service)
        experience_rows = get_experience(a.service)
        experience = as_text(experience_rows)
        team_names = get_team_names()
        client_names = sorted({r["client_name"] for r in experience_rows})

        p1 = fill(P1, RFP=rfp, FOCUS=focus)
        save("p1_prompt.txt", p1)
        if a.dry_run:
            print("1/5 Summarising RFP... (dry-run)")
            summary = "[DRY RUN: AI output would appear here]"
            save("01_rfp_summary.md", summary)
        elif a.reuse_summary:
            print(f"1/5 Reusing the summary in {a.reuse_summary} (no AI call; use the same --pages as that run)...")
            summary = auto_fix_summary(Path(a.reuse_summary).read_text(encoding="utf-8", errors="replace"))
            sum_issues = lint_summary(summary, rfp)
            sum_score = lint_score(sum_issues)[0]
            save("01_rfp_summary.md", summary)
            save("01_summary_lint.md", render_lint(sum_issues, "Rule check of the RFP summary"))
            print(f"    Summary rule score: {sum_score}/100")
        else:
            n_cand = max(1, a.summary_candidates)
            print(f"1/5 Summarising RFP ({n_cand} candidate{'s' if n_cand > 1 else ''})...")
            if n_cand == 1:
                raws = [ask_ai(p1, a.provider)]
            else:
                with ThreadPoolExecutor(max_workers=n_cand) as ex:
                    raws = list(ex.map(lambda _: ask_ai(p1, a.provider), range(n_cand)))
            scored = []
            for k, raw in enumerate(raws, 1):
                fixed = auto_fix_summary(raw)
                iss = lint_summary(fixed, rfp)
                scored.append((lint_score(iss)[0], k, fixed, iss))
                if n_cand > 1:
                    save(f"01_rfp_summary_candidate{k}.md", fixed)
                    print(f"    candidate {k}: rule score {scored[-1][0]}/100")
            scored.sort(key=lambda x: (-x[0], x[1]))
            sum_score, _, summary, sum_issues = scored[0]
            sum_fails = lint_score(sum_issues)[1]
            if (sum_fails > 0 or sum_score < 95) and a.max_fix_rounds > 0:
                print(f"    Summary rule score {sum_score}/100: asking for small edits...")
                reply = ask_ai(fill(P6, ISSUES=issue_lines(sum_issues), RFP=rfp, SUMMARY=summary), a.provider, fast=True)
                save("07_summary_repair_edits.txt", reply)
                cand, applied, skipped = apply_edits(summary, reply)
                cand = auto_fix_summary(cand)
                cand_issues = lint_summary(cand, rfp)
                cand_score = lint_score(cand_issues)[0]
                print(f"    Edits applied: {applied}, skipped: {skipped}. Score {sum_score} -> {cand_score}.")
                if applied > 0 and cand_score > sum_score:
                    save("01_rfp_summary_initial.md", summary)
                    summary, sum_issues, sum_score = cand, cand_issues, cand_score
                else:
                    print("    Summary repair rejected: it did not improve the summary, so the previous version is kept.")
            save("01_rfp_summary.md", summary)
            save("01_summary_lint.md", render_lint(sum_issues, "Rule check of the RFP summary"))
            print(f"    Summary rule score: {sum_score}/100")
        draft = step("2/5 Drafting proposal...", "p2_prompt.txt",
                     fill(P2, SUMMARY=summary, SECTIONS=sections, PRICING=pricing, EXPERIENCE=experience, FOCUS=focus),
                     "02_draft.md")

        # automatic fixes + rule checker + small AI edits (skipped in dry-run)
        if not a.dry_run:
            draft = auto_fix(draft)
            save("02_draft.md", draft)
            issues = lint_draft(draft, rfp, summary, team_names, client_names)
            score0, f0, w0 = lint_score(issues)
            save("06_lint_initial.md", render_lint(issues, "Rule check of the first draft"))
            print(f"3/5 Rule check: {score0}/100 (failing checks {f0}, warning checks {w0})")
            save("02_draft_initial.md", draft)
            rounds = 0
            cur_score, cur_fails, _ = lint_score(issues)
            while (cur_fails > 0 or cur_score < 90) and rounds < a.max_fix_rounds:
                rounds += 1
                print(f"    Repair round {rounds}: asking for small edits...")
                reply = ask_ai(fill(P5, ISSUES=issue_lines(issues), SUMMARY=summary, DRAFT=draft), a.provider, fast=True)
                save(f"07_repair_round{rounds}_edits.txt", reply)
                candidate, applied, skipped = apply_edits(draft, reply)
                candidate = auto_fix(candidate)
                new_issues = lint_draft(candidate, rfp, summary, team_names, client_names)
                s1, f1, w1 = lint_score(new_issues)
                print(f"    Edits applied: {applied}, skipped: {skipped}. Score {cur_score} -> {s1}.")
                if applied == 0 or s1 <= cur_score or f1 > cur_fails:
                    print("    Repair rejected: it did not improve the draft, so the previous version is kept.")
                    break
                draft, issues = candidate, new_issues
                cur_score, cur_fails = s1, f1
                save("02_draft.md", draft)
            save("06_lint_final.md", render_lint(issues, "Rule check of the final draft"))
            print(f"    Final rule score: {cur_score}/100")
        else:
            print("3/5 Rule check skipped (dry-run).")

        review = questions = ""
        review_repair = (not a.no_review and not a.no_review_repair and not a.dry_run and a.max_fix_rounds > 0)
        if review_repair:
            # the review runs first, its quoted violations are fixed, and the questions/matrix then use the fixed draft
            review = step("4/5 Reviewing draft...", "p3_prompt.txt", fill(P3, SUMMARY=summary, EXPERIENCE=experience, DRAFT=draft),
                          "03_review.md", review_provider)
            kept, dropped = review_findings(review, draft)
            print(f"    Reviewer findings with a quote found in the draft: {len(kept)} (dropped {len(dropped)} without a matching quote)")
            notes_md = ["# Reviewer findings sent to the repair step", "",
                        "Only findings whose quote really occurs in the draft are used. 03_review.md reviews the draft "
                        "BEFORE these fixes; 06_lint_final.md and 02_draft.md are after them.", "", "## Used"]
            notes_md += [f"- {k}" for k in kept] or ["- none"]
            notes_md += ["", "## Dropped (quote not found in the draft)"] + ([f"- {d}" for d in dropped] or ["- none"])
            if kept:
                lines_ri = []
                for k in kept:
                    qs = re.findall(r'["\u201c]([^"\u201d]{12,400})["\u201d]', k)
                    ev = rfp_evidence(qs[0], rfp) if qs else ""
                    lines_ri.append(f"- [REVIEW] {k}" + (f"\n  RFP TEXT CLOSEST TO THIS QUOTE: {ev}" if ev else ""))
                review_issues = "\n".join(lines_ri)
                lint_part = issue_lines(issues)
                reply = ask_ai(fill(P5, ISSUES=review_issues + ("\n" + lint_part if lint_part else ""), SUMMARY=summary, DRAFT=draft),
                               a.provider, fast=True)
                save("07_review_repair_edits.txt", reply)
                candidate, applied, skipped = apply_edits(draft, reply)
                candidate = auto_fix(candidate)
                new_issues = lint_draft(candidate, rfp, summary, team_names, client_names)
                s1, f1, _ = lint_score(new_issues)
                print(f"    Review fixes applied: {applied}, skipped: {skipped}. Rule score {cur_score} -> {s1}.")
                if applied and s1 >= cur_score and f1 <= cur_fails:
                    save("02_draft_before_review_fixes.md", draft)
                    draft, issues, cur_score, cur_fails = candidate, new_issues, s1, f1
                    save("02_draft.md", draft)
                    save("06_lint_final.md", render_lint(issues, "Rule check of the final draft (after review fixes)"))
                    notes_md += ["", f"Result: {applied} edit(s) applied, rule score now {cur_score}/100."]
                else:
                    print("    Review fixes rejected: they made the rule check worse, so the previous draft is kept.")
                    notes_md += ["", "Result: the edits were rejected because they made the rule check worse."]
            save("03_review_fixes.md", "\n".join(notes_md))
            if not a.no_questions:
                questions = step("5/5 Clarification questions + compliance matrix...", "p4_prompt.txt",
                                 fill(P4, SUMMARY=summary, DRAFT=draft), "04_internal_questions_and_matrix.md", None, True)
        else:
            p3 = fill(P3, SUMMARY=summary, EXPERIENCE=experience, DRAFT=draft)
            p4 = fill(P4, SUMMARY=summary, DRAFT=draft)
            jobs = []
            if not a.no_review:
                jobs.append(("review", "4/5 Reviewing draft...", "p3_prompt.txt", p3, "03_review.md", review_provider, False))
            if not a.no_questions:
                jobs.append(("questions", "5/5 Clarification questions + compliance matrix...", "p4_prompt.txt", p4,
                             "04_internal_questions_and_matrix.md", None, True))
            if not jobs:
                print("4/5 and 5/5 skipped (--no-review and --no-questions).")
            elif a.sequential or len(jobs) == 1:
                for key, lab, pn, pr, rn, prov, fast in jobs:
                    res = step(lab, pn, pr, rn, prov, fast)
                    review, questions = (res, questions) if key == "review" else (review, res)
            else:
                with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
                    futs = {key: ex.submit(step, lab.replace("...", " (parallel)..."), pn, pr, rn, prov, fast)
                            for key, lab, pn, pr, rn, prov, fast in jobs}
                    review, questions = futs["review"].result(), futs["questions"].result()

        # questions/matrix: remove abbreviations and bodies that the RFP never names (one small edit call, only if needed)
        if questions and not a.dry_run and a.max_fix_rounds > 0:
            ground = rfp + "\n" + summary
            odd_q = outside_acronyms(questions, ground)
            if odd_q:
                print(f"    Questions/matrix use terms not in the RFP ({', '.join(odd_q)}): asking for small edits...")
                q_issues = "\n".join(f"- '{t}' does not appear in the RFP TEXT. Write the RFP's own words instead, or delete it "
                                     f"(and any question that depends on it)." for t in odd_q)
                reply = ask_ai(fill(P7, ISSUES=q_issues, SUMMARY=summary, DOC=questions), a.provider, fast=True)
                save("07_questions_repair_edits.txt", reply)
                cand, applied, _ = apply_edits(questions, reply)
                cand = fix_latex(cand)
                if applied and len(outside_acronyms(cand, ground)) < len(odd_q):
                    save("04_internal_questions_and_matrix_initial.md", questions)
                    questions = cand
                    save("04_internal_questions_and_matrix.md", questions)
                    print(f"    Edits applied: {applied}. Terms left: {', '.join(outside_acronyms(cand, ground)) or 'none'}.")
                else:
                    print("    Question edits rejected: they did not reduce the outside terms.")

        if not a.dry_run:  # outside-knowledge check on the review and the questions/matrix as well
            ground = rfp + "\n" + summary
            lines = ["# Terms not found in the RFP text given to the AI", "",
                     "These abbreviations appear in the AI's output but nowhere in the RFP pages you provided. "
                     "They may be outside knowledge (verify them) or may come from RFP pages you did not include.", ""]
            for name, text in (("RFP summary", summary), ("Draft (client-facing part)", split_draft(draft)[0]), ("Review", review),
                               ("Questions and matrix", questions)):
                odd = outside_acronyms(text, ground)
                lines.append(f"- {name}: " + (", ".join(odd) if odd else "none"))
            save("08_outside_terms_check.md", "\n".join(lines))
            out_lines = ["# RFP lists copied only partly (a hint for the human reviewer; not part of any score)", "",
                         "Each line is a list from the RFP (for example the duties and levies) that the text repeats mostly "
                         "but not completely. Check whether the missing items were left out on purpose.", ""]
            for name, text in (("RFP summary", summary), ("Draft (client-facing part)", split_draft(draft)[0])):
                gaps = list_gaps(text, rfp)
                out_lines.append(f"## {name}: {len(gaps)} list(s)")
                out_lines += [f"- missing: {', '.join(miss)}  (RFP list: {', '.join(items[:10])})" for miss, items in gaps] or ["- none"]
                out_lines.append("")
            save("09_list_check.md", "\n".join(out_lines))
    except LLMError as e:
        sys.exit(f"\nStopped: {e}\nEverything finished so far is saved in {out.resolve()}")

    manual_count, manual_md = extract_manual_inputs(draft)
    save("05_manual_inputs_checklist.md", manual_md)

    print(f"\nDone. Files saved in: {out.resolve()}")
    if not a.dry_run:
        print(f"Tags to resolve before submission: {manual_count} (see 05_manual_inputs_checklist.md)")
    print(f"Total time: {(time.time() - t_start) / 60:.1f} minutes.")
    print("Reminder: a human must fill every tag, verify every number and remove INTERNAL NOTES before submission.")


if __name__ == "__main__":
    main()