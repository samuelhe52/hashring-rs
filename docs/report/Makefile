INPUT ?= final-report.md
OUTPUT ?= build/$(basename $(notdir $(INPUT))).pdf

.PHONY: pdf figures

pdf:
	sh rendering/build.sh "$(INPUT)" "$(OUTPUT)"

figures:
	python3 assets/gen_ring_example.py
