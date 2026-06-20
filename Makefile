.PHONY: test vet bench bench-fast charts pdf clean
test: ; go test ./...
vet: ; go vet ./...
bench: ; go run ./cmd/bench 4000000 results
bench-fast: ; go run ./cmd/bench 500000 results
charts: ; python3 viz/render_charts.py results
pdf:
	cd docs/_report && pandoc research_report.md -o ../research_report.pdf \
	    --pdf-engine=typst --toc --toc-depth=2 --number-sections --resource-path=.:../..
clean: ; rm -rf results/figures bench
