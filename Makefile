test:
	python -m pytest -q

run:
	python -m uvicorn job_broker.main:app --host 127.0.0.1 --port 8000

replay:
	python -m job_broker.replay --trace data/01a_trace.csv --policy round_robin_priority

replay-fifo:
	python -m job_broker.replay --trace data/01a_trace.csv --policy fifo_priority
