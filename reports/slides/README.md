# Mini-project slides

**Real-Time Fraud Detection with a Kappa Architecture.** 20 minutes, recorded as one
video; each member records their own part. Beamer, same look as `../seminar/` (Boadilla,
HCMUT style, school logo top right).

| Part | Owner | File | Content | Time |
|---|---|---|---|---|
| A | Kha Sang | `parts/a-system.tex` | Problem, architecture, infrastructure, demo, E1 throughput | 7 min |
| B | Nguyễn Văn Tâm | `parts/b-rules.tex` | Rules, `decide()`, E2 latency, E4 rules and Bloom filter | 6 min |
| C | Lê Đức Phương | `parts/c-model.tex` | Online model, E3 accuracy and ablation, limits | 6 min |
| Close | shared | `main.tex` | What we built, numbers vs. goals, Questions | 1 min |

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
  `../seminar/preamble.tex` via `\input`; change them there.
- Figures resolve from `figures/`, `../seminar/figures/`, `../../docs/figures/` and
  `../report/images/`. Reuse the committed project figures; do not copy them here.
- Every number on a slide comes from `docs/experiments.md` or `docs/figures/*.json`.
- `\todo{...}` marks what is still missing; it prints in red. `make todo` must show 0
  before recording.
- Speaker notes go in `\note{...}`, starting with the time budget for the frame.
