# PGXN builds the qualified Rust sources. Install the same SQL as the release binaries.
PG_CONFIG ?= $(shell command -v pg_config)
libdir := $(shell "$(PG_CONFIG)" --pkglibdir)
extdir := $(shell "$(PG_CONFIG)" --sharedir)/extension
stage := $(CURDIR)/target/pgxn
catalog := $(wildcard sql/archive/pg_trickle--*.sql)

.PHONY: all install
all:
	cargo metadata --locked --format-version 1 > /dev/null
	cargo pgrx package --pg-config "$(PG_CONFIG)" --out-dir "$(stage)"
	grep -Fx "default_version = '$(patsubst sql/archive/pg_trickle--%.sql,%,$(catalog))'" "$(stage)$(extdir)/pg_trickle.control"
	cp "$(catalog)" "$(stage)$(extdir)/$(notdir $(catalog))"

install:
	install -d "$(DESTDIR)$(libdir)" "$(DESTDIR)$(extdir)"
	install -m 755 "$(stage)$(libdir)/pg_trickle.so" "$(DESTDIR)$(libdir)/"
	install -m 644 "$(stage)$(extdir)/pg_trickle.control" "$(catalog)" sql/pg_trickle--*--*.sql "$(DESTDIR)$(extdir)/"
