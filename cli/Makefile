CC ?= cc
CFLAGS ?= -O2
CFLAGS += -std=c17 -Wall -Wextra -Wpedantic
LDLIBS = -lsqlite3 -lm

all: aranet4-read

aranet4-read: aranet4-read.c
	$(CC) $(CFLAGS) $(LDFLAGS) $< $(LDLIBS) -o $@

# Same program without the single-device index probe, for benchmarks only.
aranet4-read-noprobe: aranet4-read.c
	$(CC) $(CFLAGS) -DARANET4_NO_INDEX_PROBE $(LDFLAGS) $< $(LDLIBS) -o $@

test: aranet4-read
	../.venv/bin/python -B test_read.py

bench: aranet4-read aranet4-read-noprobe
	../.venv/bin/python -B bench.py

clean:
	rm -f aranet4-read aranet4-read-noprobe

.PHONY: all test bench clean
