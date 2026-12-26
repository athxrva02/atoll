package io.atoll.failure;

import io.atoll.ring.Node;
import io.atoll.versioning.Record;

/**
 * A record a substitute is holding on behalf of an unreachable intended owner (spec §7), to be
 * delivered when that owner recovers. {@code storedAtMillis} drives retention expiry.
 */
public record Hint(Node intendedNode, String key, Record record, long storedAtMillis) {}
