OUT ?= binary-multiset
SHA := $(shell shasum -a 256 verify.c | cut -d ' ' -f 1)
FLAGS = -std=c11 -Wall -Wextra -Werror -pedantic -O2 -DSOURCE_SHA='"$(SHA)"'

.PHONY: build faults test
build:
	test "$$(printf %s "$(SHA)" | wc -c)" -eq 64
	$(CC) $(FLAGS) $(CFLAGS) -DTOOL_NAME='"binary-multiset/1.0"' verify.c -o "$(OUT)" $$(pkg-config --cflags --libs libcrypto)

faults:
	test "$(OUT)" != binary-multiset
	$(CC) $(FLAGS) $(CFLAGS) -DTOOL_NAME='"fault-test"' faults.c -o "$(OUT)" $$(pkg-config --cflags --libs libcrypto)

test:
	python3 ../test_binary_multiset.py
