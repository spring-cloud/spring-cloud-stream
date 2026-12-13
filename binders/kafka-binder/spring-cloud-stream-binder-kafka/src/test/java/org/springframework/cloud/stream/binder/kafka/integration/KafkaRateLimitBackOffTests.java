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

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.RateLimitedException;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A function signalling a rate limit is redelivered after the delay, the attempt is not
 * counted against maxAttempts and nothing reaches the DLQ.
 *
 * @author Chetan Marisetty
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"spring.kafka.consumer.auto-offset-reset=earliest",
		"spring.cloud.function.definition=rateLimited",
		"spring.cloud.stream.bindings.rateLimited-in-0.destination=rateLimitIn",
		"spring.cloud.stream.bindings.rateLimited-in-0.group=rl",
		"spring.cloud.stream.bindings.rateLimited-in-0.consumer.max-attempts=2",
		"spring.cloud.stream.bindings.rateLimited-in-0.consumer.back-off-initial-interval=100",
		"spring.cloud.stream.kafka.bindings.rateLimited-in-0.consumer.enable-dlq=true"})
@EmbeddedKafka(partitions = 1, topics = { "rateLimitIn", "error.rateLimitIn.rl" })
@DirtiesContext
class KafkaRateLimitBackOffTests {

	static final long RETRY_AFTER_MS = 200;

	// more rate-limited calls than maxAttempts (2): without the feature the record would be DLQ'd
	static final int RATE_LIMITED_CALLS = 3;

	@Test
	void rateLimitedRecordIsRedeliveredAfterDelayWithoutCountingAttemptOrDlq(
			@Autowired StreamBridge streamBridge, @Autowired EmbeddedKafkaBroker broker,
			@Autowired RateLimitConfig config) throws Exception {

		streamBridge.send("rateLimitIn", "hello");

		assertThat(config.processed.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(config.invocations.get()).isEqualTo(RATE_LIMITED_CALLS + 1);
		assertThat(config.payloads).hasSize(RATE_LIMITED_CALLS + 1).allMatch(p -> p.contains("hello"));
		long elapsedMs = TimeUnit.NANOSECONDS.toMillis(
				config.timestamps.get(config.timestamps.size() - 1) - config.timestamps.get(0));
		assertThat(elapsedMs).isGreaterThanOrEqualTo(RATE_LIMITED_CALLS * RETRY_AFTER_MS);

		Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "rl-dlq-check", false);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		try (KafkaConsumer<byte[], byte[]> dlqConsumer = new KafkaConsumer<>(props)) {
			broker.consumeFromAnEmbeddedTopic(dlqConsumer, "error.rateLimitIn.rl");
			ConsumerRecords<byte[], byte[]> dlq = KafkaTestUtils.getRecords(dlqConsumer, Duration.ofSeconds(2));
			assertThat(dlq.count()).isZero();
		}
	}

	@EnableAutoConfiguration
	@Configuration
	public static class RateLimitConfig {

		final AtomicInteger invocations = new AtomicInteger();

		final List<Long> timestamps = new CopyOnWriteArrayList<>();

		final List<String> payloads = new CopyOnWriteArrayList<>();

		final CountDownLatch processed = new CountDownLatch(1);

		@Bean
		public Consumer<String> rateLimited() {
			return payload -> {
				this.timestamps.add(System.nanoTime());
				this.payloads.add(payload);
				if (this.invocations.incrementAndGet() <= RATE_LIMITED_CALLS) {
					throw new RateLimitedException(Duration.ofMillis(RETRY_AFTER_MS), "429 Too Many Requests");
				}
				this.processed.countDown();
			};
		}

	}

}
