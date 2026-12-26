package io.atoll.replication;

import io.atoll.ring.Node;
import io.atoll.versioning.Record;
import java.util.List;
import java.util.Optional;

/**
 * Node-to-node replica calls (spec §3.2). Kept behind an interface so the HTTP/JSON
 * implementation can be swapped (e.g. for gRPC) without touching coordinator logic.
 * Both methods throw on transport failure (a down/unreachable replica); an <em>absent</em>
 * key is a successful {@link Optional#empty()} read, distinct from a failure.
 */
public interface InternalTransport {

    /** Write a record to a replica, optionally with hints for unreachable intended owners. */
    void write(Node node, String key, Record record, List<String> hintFor);

    Optional<Record> read(Node node, String key);
}
