package io.atoll.api;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.head;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.atoll.config.AtollProperties;
import io.atoll.coordinator.Coordinator;
import io.atoll.failure.HintStore;
import io.atoll.membership.ClusterMembership;
import io.atoll.membership.MembershipTable;
import io.atoll.replication.InternalTransport;
import io.atoll.replication.LocalReplica;
import io.atoll.ring.Node;
import io.atoll.storage.InMemoryStorageEngine;
import io.atoll.versioning.LamportClock;
import io.atoll.versioning.Record;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class KvControllerTest {

    /** Single-node coordinator: quorum met locally (N=R=W=1). */
    private static MockMvc singleNode() {
        return mvc(1, 1, 1);
    }

    /** N=3,R=W=2 but only one node in the ring: every request fails quorum. */
    private static MockMvc underQuorum() {
        return mvc(3, 2, 2);
    }

    private static MockMvc mvc(int n, int r, int w) {
        AtollProperties props = new AtollProperties(
                "node1", List.of(), n, r, w, 128, "inmemory", 1000, 5000, 3_600_000, 86_400_000);
        LamportClock clock = new LamportClock();
        MembershipTable table = new MembershipTable(
                new Node("node1", 8080), List.of(), 5000, 1, System::currentTimeMillis);
        Coordinator coordinator = new Coordinator(
                new ClusterMembership(table, props),
                new LocalReplica(new InMemoryStorageEngine(), clock),
                new HintStore(),
                unreachableTransport(),
                Executors.newSingleThreadExecutor(),
                clock,
                props);
        return MockMvcBuilders.standaloneSetup(new KvController(coordinator)).build();
    }

    private static InternalTransport unreachableTransport() {
        return new InternalTransport() {
            @Override
            public void write(Node node, String key, Record record, List<String> hintFor) {
                throw new UnsupportedOperationException("no peers in single-node test");
            }

            @Override
            public Optional<Record> read(Node node, String key) {
                throw new UnsupportedOperationException("no peers in single-node test");
            }
        };
    }

    @Test
    void getMissingKeyReturns404() throws Exception {
        singleNode().perform(get("/kv/missing")).andExpect(status().isNotFound());
    }

    @Test
    void putThenGetReturnsValue() throws Exception {
        MockMvc mvc = singleNode();
        mvc.perform(put("/kv/foo").content("bar")).andExpect(status().isOk());
        mvc.perform(get("/kv/foo")).andExpect(status().isOk()).andExpect(content().string("bar"));
    }

    @Test
    void deleteThenGetReturns404() throws Exception {
        MockMvc mvc = singleNode();
        mvc.perform(put("/kv/foo").content("bar")).andExpect(status().isOk());
        mvc.perform(delete("/kv/foo")).andExpect(status().isOk());
        mvc.perform(get("/kv/foo")).andExpect(status().isNotFound());
    }

    @Test
    void returns503WhenQuorumCannotBeMet() throws Exception {
        underQuorum()
                .perform(put("/kv/foo").content("bar"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("quorum_not_met"))
                .andExpect(jsonPath("$.required").value(2));
    }

    @Test
    void returnsVersionHeadersAndSupportsHeadAndPerRequestQuorumOverride() throws Exception {
        MockMvc mvc = underQuorum(); // default N=3, R=2, W=2 fails on 1 node, but ?w=1 / ?r=1 succeeds!
        mvc.perform(put("/kv/tuned").param("w", "1").content("fast-write"))
                .andExpect(status().isOk())
                .andExpect(header().exists("ETag"))
                .andExpect(header().string(KvController.HEADER_COORDINATOR, "node1"))
                .andExpect(header().string(KvController.HEADER_QUORUM, "W=1/N=3"));

        mvc.perform(head("/kv/tuned").param("r", "1"))
                .andExpect(status().isOk())
                .andExpect(header().exists(KvController.HEADER_LAMPORT_TS))
                .andExpect(header().string(KvController.HEADER_QUORUM, "R=1/N=3"));

        mvc.perform(get("/kv/tuned").param("r", "1"))
                .andExpect(status().isOk())
                .andExpect(content().string("fast-write"))
                .andExpect(header().exists("ETag"));

        // Invalid quorum (> N or < 1) returns 400 Bad Request with JSON error payload
        mvc.perform(get("/kv/tuned").param("r", "99"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("invalid_quorum"));
        mvc.perform(put("/kv/tuned").param("w", "0").content("x"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("invalid_quorum"));
    }
}
