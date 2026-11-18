.PHONY: all watch todo clean

all: ## build main.pdf
	latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex

watch: ## rebuild on every save
	latexmk -pdf -pvc -interaction=nonstopmode main.tex

todo: ## list placeholders left, per part
	@grep -c '\\todo{' parts/*.tex || [ $$? -eq 1 ]

clean: ## remove build files
	latexmk -C
