package io.atoll;

import static org.assertj.core.api.Assertions.assertThat;

import io.atoll.config.AtollProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest
@TestPropertySource(
        properties = {
            "atoll.node-id=node1",
            "atoll.seeds=node1:8080",
            "atoll.storage-engine=inmemory"
        })
class AtollApplicationTests {

    @Autowired AtollProperties props;

    @Test
    void contextLoadsAndAppliesDefaults() {
        assertThat(props.nodeId()).isEqualTo("node1");
        assertThat(props.n()).isEqualTo(3);
        assertThat(props.r()).isEqualTo(2);
        assertThat(props.w()).isEqualTo(2);
        assertThat(props.vnodes()).isEqualTo(128);
    }
}
