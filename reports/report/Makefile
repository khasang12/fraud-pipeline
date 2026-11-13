.PHONY: all watch todo figures clean

CHROME ?= /Applications/Google Chrome.app/Contents/MacOS/Google Chrome
SVG := $(abspath ../../docs/figures/architecture.svg)

all: ## build main.pdf
	latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex

watch: ## rebuild on every save
	latexmk -pdf -pvc -interaction=nonstopmode main.tex

todo: ## \dy placeholders left, per chapter file
	@for f in sections/*.tex; do printf '%-32s %s\n' $$f $$(grep -o '\\dy{' $$f | wc -l); done

# The SVG is 1040x580 px; the wrapper sets the PDF page to that size so nothing is cropped.
# Its animated dots start at opacity 0, so the printed frame is clean.
figures: ## images/architecture.pdf from docs/figures/architecture.svg (headless Chrome)
	@tmp=$$(mktemp -d) && \
	printf '<!doctype html><style>@page{size:1040px 580px;margin:0}html,body{margin:0;overflow:hidden}img{display:block}</style><img src="file://%s" width="1040" height="580">' "$(SVG)" > $$tmp/a.html && \
	"$(CHROME)" --headless=new --disable-gpu --no-pdf-header-footer --print-to-pdf=images/architecture.pdf file://$$tmp/a.html

clean: ## remove build files
	latexmk -C
