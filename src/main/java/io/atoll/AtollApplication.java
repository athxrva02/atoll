package io.atoll;

import io.atoll.config.AtollProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(AtollProperties.class)
public class AtollApplication {

    public static void main(String[] args) {
        SpringApplication.run(AtollApplication.class, args);
    }
}
