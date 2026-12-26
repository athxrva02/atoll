package io.atoll.coordinator;

import io.atoll.config.AtollProperties;
import io.atoll.failure.HintStore;
import io.atoll.membership.ClusterMembership;
import io.atoll.metrics.AtollMetrics;
import io.atoll.replication.InternalTransport;
import io.atoll.replication.LocalReplica;
import io.atoll.replication.QuorumCollector;
import io.atoll.replication.QuorumNotMetException;
import io.atoll.ring.Node;
import io.atoll.versioning.LwwResolver;
import io.atoll.versioning.Record;
import io.atoll.versioning.VersionStamper;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Per-request coordination (spec §5, §7). Any node coordinates: it stamps a Lamport timestamp and
 * fans out to the first N <em>available</em> nodes clockwise (sloppy quorum). When an intended owner
 * is DEAD, a substitute takes its slot and holds a hint for it. Writes return at W acks, reads at R
 * responses; reads resolve by LWW and asynchronously repair stale responders.
 */
@Component
public class Coordinator {

    private static final Logger log = LoggerFactory.getLogger(Coordinator.class);

    private final ClusterMembership membership;
    private final LocalReplica local;
    private final HintStore hints;
    private final InternalTransport transport;
    private final ExecutorService executor;
    private final ExecutorService readRepairExecutor;
    private final VersionStamper clock;
    private final String coordinatorId;
    private final int n;
    private final int r;
    private final int w;
    private final AtollMetrics metrics;

    public Coordinator(
            ClusterMembership membership,
            LocalReplica local,
            HintStore hints,
            InternalTransport transport,
            ExecutorService coordinatorExecutor,
            VersionStamper clock,
            AtollProperties props) {
        this(
                membership,
                local,
                hints,
                transport,
                coordinatorExecutor,
                coordinatorExecutor,
                clock,
                props,
                AtollMetrics.noop());
    }

    @Autowired
    public Coordinator(
            ClusterMembership membership,
            LocalReplica local,
            HintStore hints,
            InternalTransport transport,
            @Qualifier("coordinatorExecutor") ExecutorService coordinatorExecutor,
            @Qualifier("readRepairExecutor") ExecutorService readRepairExecutor,
            VersionStamper clock,
            AtollProperties props,
            AtollMetrics metrics) {
        this.membership = membership;
        this.local = local;
        this.hints = hints;
        this.transport = transport;
        this.executor = coordinatorExecutor;
        this.readRepairExecutor = readRepairExecutor;
        this.clock = clock;
        this.coordinatorId = props.nodeId();
        this.n = props.n();
        this.r = props.r();
        this.w = props.w();
        this.metrics = metrics;
    }

    public int n() {
        return n;
    }

    public int r() {
        return r;
    }

    public int w() {
        return w;
    }

    public void put(String key, byte[] value) {
        putWithQuorum(key, value, null);
    }

    public WriteResult putWithQuorum(String key, byte[] value, Integer wOverride) {
        int effectiveW = resolveQuorum("w", wOverride, w);
        Record rec = Record.value(value, clock.tick(), coordinatorId);
        return write(key, rec, effectiveW);
    }

    public void delete(String key) {
        deleteWithQuorum(key, null);
    }

    public WriteResult deleteWithQuorum(String key, Integer wOverride) {
        int effectiveW = resolveQuorum("w", wOverride, w);
        Record rec = Record.tombstone(clock.tick(), coordinatorId);
        return write(key, rec, effectiveW);
    }

    /** Returns the value, or empty if the key is absent or resolves to a tombstone (→ 404). */
    public Optional<byte[]> get(String key) {
        return getWithQuorum(key, null).map(ReadResult::value);
    }

    /** Returns the value and winning version metadata, supporting an optional per-request R override. */
    public Optional<ReadResult> getWithQuorum(String key, Integer rOverride) {
        int effectiveR = resolveQuorum("r", rOverride, r);
        List<Node> targets = availableTargets(key);
        List<CompletableFuture<NodeRead>> reads = new ArrayList<>(targets.size());
        for (Node node : targets) {
            reads.add(CompletableFuture.supplyAsync(() -> new NodeRead(node, readReplica(node, key)), executor));
        }

        List<NodeRead> responses = join(QuorumCollector.collect(reads, effectiveR));
        List<Record> present = new ArrayList<>(responses.size());
        for (NodeRead nr : responses) {
            if (nr.record().isPresent()) {
                Record rec = nr.record().get();
                clock.observe(rec.lamportTs());
                present.add(rec);
            }
        }

        Optional<Record> winner = LwwResolver.resolve(present);
        winner.ifPresent(wRec -> readRepair(key, wRec, responses));

        return winner.filter(record -> !record.deleted())
                .map(rec -> new ReadResult(rec.value(), rec.lamportTs(), rec.coordinatorId(), effectiveR, n));
    }

    private WriteResult write(String key, Record record, int effectiveW) {
        List<Node> ordered = clockwiseNodes(key);
        int intendedCount = Math.min(n, ordered.size());
        List<Node> intended = ordered.subList(0, intendedCount);
        List<Node> targets = new ArrayList<>(intendedCount);
        boolean allIntendedAvailable = true;
        for (int i = 0; i < ordered.size() && targets.size() < n; i++) {
            Node candidate = ordered.get(i);
            if (membership.isAvailable(candidate)) {
                targets.add(candidate);
            } else if (i < intendedCount) {
                allIntendedAvailable = false;
            }
        }
        // Fast path: when all intended owners are healthy (common case), no hint map allocation needed.
        Map<Node, List<String>> hintsByTarget =
                allIntendedAvailable ? Map.of() : assignHints(intended, targets, ordered);

        List<CompletableFuture<Node>> writes = new ArrayList<>(targets.size());
        for (Node node : targets) {
            List<String> nodeHints = hintsByTarget.isEmpty() ? List.of() : hintsByTarget.getOrDefault(node, List.of());
            writes.add(CompletableFuture.supplyAsync(
                    () -> {
                        writeReplica(node, key, record, nodeHints);
                        return node;
                    },
                    executor));
        }

        join(QuorumCollector.collect(writes, effectiveW));
        return new WriteResult(record.lamportTs(), record.coordinatorId(), effectiveW, n);
    }

    private int resolveQuorum(String param, Integer override, int defaultValue) {
        if (override == null) {
            return defaultValue;
        }
        if (override < 1 || override > n) {
            throw new IllegalArgumentException(
                    "Invalid quorum parameter '" + param + "=" + override + "': must be between 1 and N=" + n);
        }
        return override;
    }

    /** First N available nodes clockwise from the key (sloppy quorum set). */
    private List<Node> availableTargets(String key) {
        List<Node> ordered = clockwiseNodes(key);
        List<Node> targets = new ArrayList<>(Math.min(n, ordered.size()));
        for (Node candidate : ordered) {
            if (membership.isAvailable(candidate)) {
                targets.add(candidate);
                if (targets.size() == n) {
                    break;
                }
            }
        }
        return targets;
    }

    private List<Node> clockwiseNodes(String key) {
        var ring = membership.ring();
        return ring.preferenceList(key, ring.distinctNodes());
    }

    /** Assign each unreachable intended owner to the nearest clockwise target, which holds its hint. */
    private Map<Node, List<String>> assignHints(List<Node> intended, List<Node> targets, List<Node> ordered) {
        Map<Node, List<String>> byTarget = new HashMap<>();
        Set<Node> targetSet = new HashSet<>(targets);
        for (Node owner : intended) {
            if (!membership.isAvailable(owner)) {
                Node holder = nearestClockwiseTarget(owner, ordered, targetSet);
                if (holder != null) {
                    byTarget.computeIfAbsent(holder, key -> new ArrayList<>()).add(owner.address());
                }
            }
        }
        return byTarget;
    }

    private Node nearestClockwiseTarget(Node from, List<Node> ordered, Set<Node> targets) {
        int index = ordered.indexOf(from);
        if (index < 0) {
            return null;
        }
        int size = ordered.size();
        for (int step = 1; step <= size; step++) {
            Node candidate = ordered.get((index + step) % size);
            if (targets.contains(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    /** Push the winning record to any responder that returned a stale or missing record (spec §5.2). */
    private void readRepair(String key, Record winner, List<NodeRead> responses) {
        for (NodeRead response : responses) {
            boolean upToDate = response.record().map(rec -> LwwResolver.sameVersion(rec, winner)).orElse(false);
            if (!upToDate) {
                metrics.incrementReadRepairTriggered();
                CompletableFuture.runAsync(
                                () -> writeReplica(response.node(), key, winner, List.of()), readRepairExecutor)
                        .whenComplete((v, error) -> {
                            if (error != null) {
                                metrics.incrementReadRepairFailed();
                                log.debug("read repair to {} failed for key {}", response.node().address(), key);
                            }
                        });
            }
        }
    }

    private void writeReplica(Node node, String key, Record record, List<String> hintFor) {
        if (node.equals(membership.self())) {
            local.apply(key, record);
            long now = System.currentTimeMillis();
            hintFor.forEach(owner -> {
                hints.store(Node.parse(owner), key, record, now);
                metrics.incrementHintsStored();
            });
        } else {
            transport.write(node, key, record, hintFor);
        }
    }

    private Optional<Record> readReplica(Node node, String key) {
        if (node.equals(membership.self())) {
            return local.read(key);
        }
        return transport.read(node, key);
    }

    private static <T> T join(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof QuorumNotMetException q) {
                throw q;
            }
            throw e;
        }
    }

    /** A replica's response to a read: the node and the record it returned (empty = absent). */
    private record NodeRead(Node node, Optional<Record> record) {}

    /** Version and quorum metadata returned from a coordinated read. */
    public record ReadResult(byte[] value, long lamportTs, String coordinatorId, int rUsed, int n) {}

    /** Version and quorum metadata returned from a coordinated write or delete. */
    public record WriteResult(long lamportTs, String coordinatorId, int wUsed, int n) {}
}
