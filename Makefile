.PHONY: run test demo ui benchmark bench

run:
	python3 -m src demo

demo:
	@echo 'Late revocation (reversal alert)'
	@python3 -m src demo --scenario dual-clock --late revocation
	@echo 'Late filler (pass)'
	@python3 -m src demo --scenario dual-clock --late filler

test:
	python3 -m unittest discover -s tests -v

benchmark:
	python3 -m src benchmark

CALLS ?= 100000
bench:
	python3 -m src bench --calls $(CALLS)

ui:
	python3 -m src ui
