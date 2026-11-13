# Mini-project slides

**Real-Time Fraud Detection with a Kappa Architecture.** 20 minutes, recorded as one
video; each member records their own part. Beamer, same look as `../seminar-slides/`
(Boadilla, HCMUT style, school logo top right).

One pass per presenter, in this order; nobody comes back:

| Presenter | Files | Content | Time |
|---|---|---|---|
| A, Kha Sang | `main.tex` (title, overview), `parts/a-system.tex` | Problem, architecture, decision path, infrastructure, demo, E1 throughput | 7:00 |
| B, Nguyễn Văn Tâm | `parts/b-rules.tex` | Rules, `decide()`, E2 latency, E4 rules and Bloom filter | 6:00 |
| C, Lê Đức Phương | `parts/c-model.tex`, `main.tex` (closing) | Online model, E3 accuracy and ablation, limits; then what we built and Questions | 6:00 + 1:00 = 7:00 |

Edit only your own part file, so the three parts merge without conflicts. Title, agenda and
closing slides live in `main.tex`.

## Build

```sh
make        # main.pdf (latexmk + pdflatex; needs TeX Live with vntex for Vietnamese)
make watch  # rebuild on save
make todo   # placeholders left per part
```

## Conventions

- The look and macros (`\todo`, `\partslide`, `\schoollogo`) come from
  `../seminar-slides/preamble.tex` via `\input`; change them there.
- Figures resolve from `figures/`, `../seminar-slides/figures/`, `../../docs/figures/` and
  `../miniproject-report/images/`. Reuse the committed project figures; do not copy them here.
- Every number on a slide comes from `docs/experiments.md` or `docs/figures/*.json`.
- `\todo{...}` marks what is still missing; it prints in red. `make todo` must show 0
  before recording.
- Speaker notes go in `\note{...}`, starting with the time budget for the frame.
