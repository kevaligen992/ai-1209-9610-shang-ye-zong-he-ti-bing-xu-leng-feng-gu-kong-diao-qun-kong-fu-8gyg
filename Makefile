PYTHONPATH := src
PYTHON := python3

.PHONY: test demo bench verify-bench release-replay fault-replay serve

test:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m icestorage_chiller_inv.cli demo

bench:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m icestorage_chiller_inv.cli bench --items 400

verify-bench:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m icestorage_chiller_inv.cli verify-bench --items 400

release-replay:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m icestorage_chiller_inv.cli release-replay

fault-replay:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m icestorage_chiller_inv.cli fault-replay

serve:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m icestorage_chiller_inv.cli serve --host 0.0.0.0 --port 8000
