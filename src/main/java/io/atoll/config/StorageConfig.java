package io.atoll.config;

import io.atoll.storage.InMemoryStorageEngine;
import io.atoll.storage.RocksDbStorageEngine;
import io.atoll.storage.StorageEngine;
import java.nio.file.Path;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Selects the {@link StorageEngine} implementation from config (spec §3.3, §9). */
@Configuration
public class StorageConfig {

    @Bean
    public StorageEngine storageEngine(AtollProperties props) {
        if ("inmemory".equalsIgnoreCase(props.storageEngine())) {
            return new InMemoryStorageEngine();
        }
        String node = props.nodeId() == null ? "node" : props.nodeId();
        return new RocksDbStorageEngine(Path.of(props.dataDir(), node), props.rocksdbSync());
    }
}
