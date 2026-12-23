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

package org.springframework.cloud.stream.binder.kafka.integration;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.Binder;
import org.springframework.cloud.stream.binder.DefaultBinderFactory;
import org.springframework.cloud.stream.binder.kafka.KafkaBinderMetrics;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests verifying {@code spring.cloud.stream.kafka.binder.metrics.offsetLagMetricsEnabled}
 * in a multi-binder setup.
 *
 * @author David Molina Estrada
 */
@SpringBootTest(
		classes = KafkaBinderMetricsDisabledIntegrationTests.TestConfiguration.class,
		webEnvironment = SpringBootTest.WebEnvironment.NONE,
		properties = {
				"spring.cloud.function.definition=enabledConsumer;disabledConsumer",
				"spring.cloud.stream.bindings.enabledConsumer-in-0.destination=enabled-topic",
				"spring.cloud.stream.bindings.enabledConsumer-in-0.group=enabled-group",
				"spring.cloud.stream.bindings.enabledConsumer-in-0.binder=kafka1",
				"spring.cloud.stream.bindings.disabledConsumer-in-0.destination=disabled-topic",
				"spring.cloud.stream.bindings.disabledConsumer-in-0.group=disabled-group",
				"spring.cloud.stream.bindings.disabledConsumer-in-0.binder=kafka2",
				"spring.cloud.stream.binders.kafka1.type=kafka",
				"spring.cloud.stream.binders.kafka1.environment.spring.cloud.stream.kafka.binder.brokers=${spring.embedded.kafka.brokers}",
				"spring.cloud.stream.binders.kafka2.type=kafka",
				"spring.cloud.stream.binders.kafka2.environment.spring.cloud.stream.kafka.binder.brokers=${spring.embedded.kafka.brokers}",
				"spring.cloud.stream.binders.kafka2.environment.spring.cloud.stream.kafka.binder.metrics.offsetLagMetricsEnabled=false"
		})
@DirtiesContext
@EmbeddedKafka(controlledShutdown = true, topics = { "enabled-topic", "disabled-topic" })
class KafkaBinderMetricsDisabledIntegrationTests {

	@Autowired
	private DefaultBinderFactory binderFactory;

	@Autowired
	private MeterRegistry meterRegistry;

	@Test
	void offsetLagMetricsDisabledOnlyForConfiguredBinder() throws IllegalAccessException {
		ConfigurableApplicationContext kafka1Context = getBinderContext("kafka1");
		ConfigurableApplicationContext kafka2Context = getBinderContext("kafka2");

		KafkaBinderMetrics kafka1Metrics = kafka1Context.getBean(KafkaBinderMetrics.class);
		KafkaBinderMetrics kafka2Metrics = kafka2Context.getBean(KafkaBinderMetrics.class);

		assertThat(kafka1Metrics).isNotNull();
		assertThat(kafka2Metrics).isNotNull();

		ScheduledExecutorService kafka1Scheduler = getScheduler(kafka1Metrics);
		ScheduledExecutorService kafka2Scheduler = getScheduler(kafka2Metrics);

		assertThat(kafka1Scheduler).isNotNull();
		assertThat(kafka2Scheduler).isNull();

		assertThat(this.meterRegistry.find(KafkaBinderMetrics.OFFSET_LAG_METRIC_NAME)
				.tag("topic", "enabled-topic")
				.tag("group", "enabled-group")
				.gauge()).isNotNull();
		assertThat(this.meterRegistry.find(KafkaBinderMetrics.OFFSET_LAG_METRIC_NAME)
				.tag("topic", "disabled-topic")
				.meters()).isEmpty();
	}

	private ScheduledExecutorService getScheduler(KafkaBinderMetrics metrics) throws IllegalAccessException {
		Field schedulerField = ReflectionUtils.findField(KafkaBinderMetrics.class, "scheduler");
		assertThat(schedulerField).isNotNull();
		ReflectionUtils.makeAccessible(schedulerField);
		return (ScheduledExecutorService) schedulerField.get(metrics);
	}

	private ConfigurableApplicationContext getBinderContext(String binderName) throws IllegalAccessException {
		Field binderInstanceCacheField = ReflectionUtils.findField(DefaultBinderFactory.class, "binderInstanceCache");
		assertThat(binderInstanceCacheField).isNotNull();
		ReflectionUtils.makeAccessible(binderInstanceCacheField);
		@SuppressWarnings("unchecked")
		Map<String, Map.Entry<Binder<?, ?, ?>, ConfigurableApplicationContext>> binderInstanceCache =
				(Map<String, Map.Entry<Binder<?, ?, ?>, ConfigurableApplicationContext>>) binderInstanceCacheField
						.get(this.binderFactory);
		return binderInstanceCache.get(binderName).getValue();
	}

	@Configuration(proxyBeanMethods = false)
	@EnableAutoConfiguration
	static class TestConfiguration {

		@Bean
		MeterRegistry meterRegistry() {
			return new SimpleMeterRegistry();
		}

		@Bean
		Consumer<String> enabledConsumer() {
			return (message) -> {
			};
		}

		@Bean
		Consumer<String> disabledConsumer() {
			return (message) -> {
			};
		}

	}

}
