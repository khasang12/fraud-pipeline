# Seminar slides

**Stream processing: how systems compute on data that never stops.** 30 minutes in class,
then recorded as one video. Beamer, metropolis theme.

| Part | Owner | File | Content | Time |
|---|---|---|---|---|
| A | Kha Sang | `parts/a-why-streaming.tex` | Why streaming; Lambda vs. Kappa | 8 min |
| B | Nguyen Van Tam | `parts/b-time-windows-state.tex` | Time, watermarks, late data; windows, keyed state, checkpoints, delivery guarantees; engines | 14 min |
| C | Le Duc Phuong | `parts/c-probabilistic.tex` | Bloom filter, Count-Min Sketch, HyperLogLog; Q&A | 8 min |

Edit only your own part file, so the three parts merge without conflicts. Shared look and
macros live in `preamble.tex`; title, agenda and closing slide in `main.tex`.

## Build

```sh
make        # main.pdf (latexmk + pdflatex; needs a TeX Live with metropolis and FiraSans)
make watch  # rebuild on save
make todo   # placeholders left per part
```

## Conventions

- The seminar teaches concepts. Fraud detection is only the running example: use
  `\runningexample{...}`, at most one per slide.
- Share at most the architecture diagram with the mini-project. No project measurements.
- `\todo{...}` marks what is still missing; it prints in red. `make todo` must show 0
  before recording.
- Speaker notes go in `\note{...}`; keep a rough timing per slide there.
- Figures: TikZ in `figures/` (see `lambda.tex`, `kappa.tex`) or images in `figures/`.
