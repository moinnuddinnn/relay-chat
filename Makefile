CC ?= cc
CFLAGS ?= -O2 -g -std=c11 -Wall -Wextra -Wpedantic
.PHONY: all clean test
all: relay-server relay-client
relay-server: src/server.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ $< -lsqlite3
relay-client: src/client.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ $<
test: all
	python3 tests/integration.py
clean:
	rm -f relay-server relay-client
