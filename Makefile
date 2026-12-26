# Atoll — cross-platform (macOS + Linux) developer workflows.
# On macOS, automatically pins JDK 21 (preferring keg-only Homebrew openjdk@21).
# On Linux, respects the environment's JAVA_HOME / PATH.
UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S),Darwin)
  JDK21_BREW := /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
  DETECTED_JDK21 := $(shell [ -d "$(JDK21_BREW)" ] && echo "$(JDK21_BREW)" || /usr/libexec/java_home -v 21 2>/dev/null || true)
  ifneq ($(DETECTED_JDK21),)
    export JAVA_HOME := $(DETECTED_JDK21)
  endif
endif

.PHONY: build test up up-prebuilt down kill-node demo demo-resilience bench bench-baseline bench-warm chaos charts

build:
	./gradlew build

test:
	./gradlew test

up:
	docker compose up --build -d

# Instant 3-node cluster using the pre-built multi-arch GHCR image (no local Java/Gradle build)
up-prebuilt:
	docker compose -f docker-compose.quickstart.yml up -d

down:
	docker compose down

# Kill one node for resilience demos, e.g. make kill-node NODE=node2
kill-node:
	docker compose stop $(NODE)

demo:
	./scripts/demo.sh

# Sloppy-quorum + hinted-handoff demo (kills and recovers a node)
demo-resilience:
	./scripts/resilience-demo.sh

# Reproducible Java 21 HdrHistogram benchmark suites (3-node & 5-node local multi-JVM clusters)
bench:
	./scripts/run-benchmarks.sh optimized

bench-baseline:
	./scripts/run-benchmarks.sh baseline

bench-warm:
	./scripts/run-warm-study.sh

# Automated Chaos & Jepsen-style Convergence Suite (5-node RocksDB cluster)
chaos:
	./scripts/run-chaos.sh

# Regenerate all SVG charts in docs/benchmarks/ from saved CSV/JSON runs
charts:
	python3 bench/plot.py
