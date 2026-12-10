.PHONY: all clean snippets

all: posted_price_literate.pdf

snippets:
	python3 extract_snippets.py

posted_price_literate.pdf: posted_price_literate.tex extract_snippets.py
	python3 extract_snippets.py
	pdflatex -interaction=nonstopmode -halt-on-error posted_price_literate.tex
	pdflatex -interaction=nonstopmode -halt-on-error posted_price_literate.tex

clean:
	rm -f *.aux *.log *.toc *.out *.pdf
	rm -rf snippets
