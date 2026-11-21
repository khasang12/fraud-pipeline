# Phương seminar and report design

## Goal

Complete Phương's seminar slides, mini-project slides, and assigned report chapters using the results already recorded in this repository.

## Scope

- `reports/seminar-slides/parts/c-probabilistic.tex`: explain Bloom filters, Count-Min Sketch, and HyperLogLog; add compact TikZ illustrations, worked memory examples, a comparison table, and the canonical references.
- `reports/miniproject-slides/parts/c-model.tex`: explain the online model and delayed labels; present E3 metrics and ablation; explain false positives and validity limits. Existing E3 figures are reused.
- `reports/miniproject-report/sections/03_co_so_ly_thuyet.tex`, `06_danh_gia.tex`, and `07_ket_luan.tex`: replace Phương-owned outline notes with report prose, equations, figure descriptions, and conclusions grounded in the experiment docs.

## Content and style

Keep the existing Beamer and report templates. Write report prose in Vietnamese, define technical terms on first use, and keep code identifiers unchanged. Use no new dependencies. Do not invent experimental results: use `docs/experiments.md` and `docs/figures/*.json`. State data and infrastructure limitations alongside each conclusion. Add references for Bloom (1970), Count-Min Sketch (2005), and HyperLogLog (2007).

## Validation

Build the seminar deck, mini-project deck, and report with their existing Makefiles. Check Phương-owned slide placeholders and report notes, then render and visually inspect the affected PDF pages. Do not edit code or other members' assigned sections.

## Out of scope

Recording videos, merging other members' slides, changing E1-E4 results, and rewriting chapters assigned to A or B.
