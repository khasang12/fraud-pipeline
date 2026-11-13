# Báo cáo mini-project

Vietnamese LaTeX report for the mini-project, same layout as the group's HCMUT report
template (A4, 12pt, BK header, "Trang x/N" footer). Chapters are skeletons: grey italic
`\dy{...}` notes say what goes in each section and where the facts come from.

| File | Owner | Chương |
|---|---|---|
| `sections/tom_tat.tex` | A (Kha Sang) | Tóm tắt |
| `sections/01_mo_dau.tex` | A (Kha Sang) | Mở đầu |
| `sections/02_tong_quan.tex` | B (Nguyễn Văn Tâm) | Tổng quan và các công trình liên quan |
| `sections/03_co_so_ly_thuyet.tex` | C (Lê Đức Phương) | Cơ sở lý thuyết |
| `sections/04_thiet_ke.tex` | B (Nguyễn Văn Tâm) | Thiết kế hệ thống |
| `sections/05_hien_thuc.tex` | A (Kha Sang) | Hiện thực và hạ tầng |
| `sections/06_danh_gia.tex` | C (Lê Đức Phương) | Thực nghiệm và đánh giá |
| `sections/07_ket_luan.tex` | C (Lê Đức Phương) | Kết luận và hướng phát triển |
| `sections/phu_luc.tex` | A (Kha Sang) | Phụ lục |

Shared files (`main.tex`, `Bibliocosas/`, `References/refs.bib`) change only by agreement.

## Build

```sh
make           # main.pdf with pdfLaTeX via latexmk (needs TeX Live with vntex)
latexmk -xelatex main.tex   # XeLaTeX also works (TeX Gyre Termes/Heros)
make watch     # rebuild on save
make todo      # \dy placeholders left per chapter file
make figures   # images/architecture.pdf from docs/figures/architecture.svg (headless Chrome)
```

Figures in `../../docs/figures/` are found by name (`\includegraphics{fig_e2_latency.png}`).
`images/architecture.pdf` is committed; rerun `make figures` only when the SVG changes.

## Conventions

- Prose in Vietnamese. On first use, write the bold Vietnamese term, then the English term
  or acronym: `**Xử lý luồng** (stream processing)`. After that, one term per concept.
- Code identifiers, topics, commands and paths stay English, in `\texttt{}`.
- Numbers go through `\num{}` (decimal comma) and come only from `docs/experiments.md` or
  `docs/figures/*.json`.
- Acronyms go in `Bibliocosas/glossary.tex` as
  `\newacronym{key}{KEY}{English name -- nghĩa tiếng Việt}`; references in `References/refs.bib`.
- Edit only your own chapter file, so the parts merge without conflicts.
- Delete each `\dy{...}` once its section is written. `make todo` must show 0 before 25 Nov.
