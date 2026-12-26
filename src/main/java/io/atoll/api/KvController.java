package io.atoll.api;

import io.atoll.coordinator.Coordinator;
import io.atoll.coordinator.Coordinator.ReadResult;
import io.atoll.coordinator.Coordinator.WriteResult;
import io.atoll.metrics.AtollMetrics;
import io.atoll.replication.QuorumNotMetException;
import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Client-facing key-value REST API (spec §5). Any node coordinates the request.
 *
 * <p>Supports optional per-request consistency overrides ({@code ?r=} on GET/HEAD, {@code ?w=} on
 * PUT/DELETE) and returns Lamport version metadata via {@code ETag}, {@code X-Atoll-Lamport-Ts},
 * {@code X-Atoll-Coordinator}, and {@code X-Atoll-Quorum} headers.
 */
@RestController
@RequestMapping("/kv")
public class KvController {

    public static final String HEADER_LAMPORT_TS = "X-Atoll-Lamport-Ts";
    public static final String HEADER_COORDINATOR = "X-Atoll-Coordinator";
    public static final String HEADER_QUORUM = "X-Atoll-Quorum";

    private final Coordinator coordinator;
    private final AtollMetrics metrics;

    public KvController(Coordinator coordinator) {
        this(coordinator, AtollMetrics.noop());
    }

    @Autowired
    public KvController(Coordinator coordinator, AtollMetrics metrics) {
        this.coordinator = coordinator;
        this.metrics = metrics;
    }

    @GetMapping("/{key}")
    public ResponseEntity<byte[]> get(
            @PathVariable String key, @RequestParam(name = "r", required = false) Integer r) {
        long start = System.nanoTime();
        String outcome = "error";
        try {
            Optional<ReadResult> res = coordinator.getWithQuorum(key, r);
            if (res.isPresent()) {
                outcome = "ok";
                ReadResult read = res.get();
                return ResponseEntity.ok()
                        .headers(versionHeaders(read.lamportTs(), read.coordinatorId(), "R", read.rUsed(), read.n()))
                        .body(read.value());
            }
            outcome = "not_found";
            return ResponseEntity.notFound().build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } catch (IllegalArgumentException e) {
            outcome = "bad_request";
            throw e;
        } finally {
            metrics.recordRequest("get", outcome, System.nanoTime() - start);
        }
    }

    @RequestMapping(value = "/{key}", method = RequestMethod.HEAD)
    public ResponseEntity<Void> head(
            @PathVariable String key, @RequestParam(name = "r", required = false) Integer r) {
        long start = System.nanoTime();
        String outcome = "error";
        try {
            Optional<ReadResult> res = coordinator.getWithQuorum(key, r);
            if (res.isPresent()) {
                outcome = "ok";
                ReadResult read = res.get();
                return ResponseEntity.ok()
                        .headers(versionHeaders(read.lamportTs(), read.coordinatorId(), "R", read.rUsed(), read.n()))
                        .contentLength(read.value().length)
                        .build();
            }
            outcome = "not_found";
            return ResponseEntity.notFound().build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } catch (IllegalArgumentException e) {
            outcome = "bad_request";
            throw e;
        } finally {
            metrics.recordRequest("head", outcome, System.nanoTime() - start);
        }
    }

    @PutMapping("/{key}")
    public ResponseEntity<Void> put(
            @PathVariable String key,
            @RequestParam(name = "w", required = false) Integer w,
            InputStream body)
            throws IOException {
        // Raw request stream so any Content-Type works (see application.yml formcontent note).
        long start = System.nanoTime();
        String outcome = "error";
        try {
            WriteResult res = coordinator.putWithQuorum(key, body.readAllBytes(), w);
            outcome = "ok";
            return ResponseEntity.ok()
                    .headers(versionHeaders(res.lamportTs(), res.coordinatorId(), "W", res.wUsed(), res.n()))
                    .build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } catch (IllegalArgumentException e) {
            outcome = "bad_request";
            throw e;
        } finally {
            metrics.recordRequest("put", outcome, System.nanoTime() - start);
        }
    }

    @DeleteMapping("/{key}")
    public ResponseEntity<Void> delete(
            @PathVariable String key, @RequestParam(name = "w", required = false) Integer w) {
        long start = System.nanoTime();
        String outcome = "error";
        try {
            WriteResult res = coordinator.deleteWithQuorum(key, w);
            outcome = "ok";
            return ResponseEntity.ok()
                    .headers(versionHeaders(res.lamportTs(), res.coordinatorId(), "W", res.wUsed(), res.n()))
                    .build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } catch (IllegalArgumentException e) {
            outcome = "bad_request";
            throw e;
        } finally {
            metrics.recordRequest("delete", outcome, System.nanoTime() - start);
        }
    }

    @ExceptionHandler(QuorumNotMetException.class)
    public ResponseEntity<Map<String, Object>> quorumNotMet(QuorumNotMetException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", "quorum_not_met");
        body.put("required", e.required());
        body.put("available", e.available());
        body.put("message", e.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> badRequest(IllegalArgumentException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", "invalid_quorum");
        body.put("message", e.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body);
    }

    private static HttpHeaders versionHeaders(
            long lamportTs, String coordinatorId, String mode, int quorumUsed, int n) {
        HttpHeaders headers = new HttpHeaders();
        headers.setETag("\"" + lamportTs + "-" + coordinatorId + "\"");
        headers.set(HEADER_LAMPORT_TS, Long.toString(lamportTs));
        headers.set(HEADER_COORDINATOR, coordinatorId);
        headers.set(HEADER_QUORUM, mode + "=" + quorumUsed + "/N=" + n);
        return headers;
    }
}
