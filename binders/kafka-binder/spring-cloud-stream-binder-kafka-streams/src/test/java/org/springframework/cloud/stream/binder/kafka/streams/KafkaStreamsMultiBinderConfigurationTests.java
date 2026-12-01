/*
 * Copyright 2026-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.cloud.stream.binder.kafka.streams;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.cloud.stream.binder.kafka.streams.properties.KafkaStreamsBinderConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.PropertySource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that the properties of one Kafka Streams binder do not leak into another
 * binder or into the application level configuration (GH-3068).
 *
 * @author Oleg Zhurakousky
 */
class KafkaStreamsMultiBinderConfigurationTests {

	private static final String PREFIX = "spring.cloud.stream.kafka.streams.binder.";

	@TempDir
	Path tempDir;

	@Test
	void binderPropertiesDoNotLeakIntoOtherBindersOrApplicationConfiguration() throws Exception {
		Path truststore = Files.createFile(this.tempDir.resolve("secured.jks"));

		try (ConfigurableApplicationContext context = new SpringApplicationBuilder(TestApplication.class)
			.web(WebApplicationType.NONE).run("--spring.jmx.enabled=false",
				"--spring.cloud.stream.binders.kafka-open.type=kstream",
				"--spring.cloud.stream.binders.kafka-open.inherit-environment=false",
				"--spring.cloud.stream.binders.kafka-open.environment." + PREFIX + "brokers=open-host:9092",
				"--spring.cloud.stream.binders.kafka-open.environment." + PREFIX + "configuration.security.protocol=PLAINTEXT",
				"--spring.cloud.stream.binders.kafka-secured.type=kstream",
				"--spring.cloud.stream.binders.kafka-secured.inherit-environment=false",
				"--spring.cloud.stream.binders.kafka-secured.environment." + PREFIX + "brokers=secured-host:9093",
				"--spring.cloud.stream.binders.kafka-secured.environment." + PREFIX + "configuration.security.protocol=SSL",
				"--spring.cloud.stream.binders.kafka-secured.environment." + PREFIX + "configuration.ssl.truststore.location="
					+ truststore.toUri())) {

			KafkaStreamsBinderConfigurationProperties open = context.getBean(
				"kafka-open-KafkaStreamsBinderConfigurationProperties", KafkaStreamsBinderConfigurationProperties.class);
			assertThat(open.getBrokers()).containsExactly("open-host:9092");
			assertThat(open.getConfiguration()).containsEntry("security.protocol", "PLAINTEXT")
				.doesNotContainKey("ssl.truststore.location");

			KafkaStreamsBinderConfigurationProperties secured = context.getBean(
				"kafka-secured-KafkaStreamsBinderConfigurationProperties", KafkaStreamsBinderConfigurationProperties.class);
			assertThat(secured.getBrokers()).containsExactly("secured-host:9093");
			assertThat(secured.getConfiguration()).containsEntry("security.protocol", "SSL")
				.containsKey("ssl.truststore.location");

			KafkaStreamsBinderConfigurationProperties application = context.getBean(
				"binderConfigurationProperties", KafkaStreamsBinderConfigurationProperties.class);
			assertThat(application.getConfiguration()).doesNotContainKeys("security.protocol", "ssl.truststore.location");

			@SuppressWarnings("unchecked")
			Map<String, Object> global = context.getBean("streamConfigGlobalProperties", Map.class);
			assertThat(global).doesNotContainKeys("security.protocol", "ssl.truststore.location");

			for (PropertySource<?> propertySource : context.getEnvironment().getPropertySources()) {
				assertThat(propertySource.getName()).doesNotEndWith("-kafkaStreamsBinderEnv");
			}
		}
	}

	@EnableAutoConfiguration
	static class TestApplication {

	}

}
