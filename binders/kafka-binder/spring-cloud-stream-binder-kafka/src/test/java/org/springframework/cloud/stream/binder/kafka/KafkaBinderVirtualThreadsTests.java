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

package org.springframework.cloud.stream.binder.kafka;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@code spring.threads.virtual.enabled=true} makes the listener
 * container threads of consumer bindings virtual threads, and that the
 * {@code virtualThreads} consumer property can opt a binding out.
 *
 * @since 5.1.1
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
	"spring.threads.virtual.enabled=true",
	"spring.cloud.function.definition=virtualConsumer;platformConsumer",
	"spring.cloud.stream.bindings.virtualConsumer-in-0.destination=vt-default-topic",
	"spring.cloud.stream.bindings.virtualConsumer-in-0.group=vt-default-group",
	"spring.cloud.stream.bindings.platformConsumer-in-0.destination=vt-optout-topic",
	"spring.cloud.stream.bindings.platformConsumer-in-0.group=vt-optout-group",
	"spring.cloud.stream.kafka.bindings.platformConsumer-in-0.consumer.virtual-threads=false"
})
@EmbeddedKafka
@DirtiesContext
@EnabledForJreRange(min = JRE.JAVA_21)
class KafkaBinderVirtualThreadsTests {

	static final CompletableFuture<Thread> VIRTUAL_CONSUMER_THREAD = new CompletableFuture<>();

	static final CompletableFuture<Thread> PLATFORM_CONSUMER_THREAD = new CompletableFuture<>();

	@Autowired
	private StreamBridge streamBridge;

	@Test
	void globalVirtualThreadsSettingAppliesAndBindingCanOptOut() throws Exception {
		this.streamBridge.send("vt-default-topic", "hello");
		this.streamBridge.send("vt-optout-topic", "hello");

		Thread virtualThread = VIRTUAL_CONSUMER_THREAD.get(30, TimeUnit.SECONDS);
		Thread platformThread = PLATFORM_CONSUMER_THREAD.get(30, TimeUnit.SECONDS);

		assertThat(isVirtual(virtualThread)).isTrue();
		assertThat(virtualThread.getName()).startsWith("vt-default-topic.vt-default-group-");

		assertThat(isVirtual(platformThread)).isFalse();
		assertThat(platformThread.getName()).doesNotStartWith("vt-optout-topic.vt-optout-group-");
	}

	// Thread.isVirtual() is Java 21 API; the module is compiled with a Java 17 target.
	static boolean isVirtual(Thread thread) {
		try {
			return (boolean) Thread.class.getMethod("isVirtual").invoke(thread);
		}
		catch (ReflectiveOperationException ex) {
			throw new IllegalStateException(ex);
		}
	}

	@EnableAutoConfiguration
	@Configuration
	static class Config {

		@Bean
		Consumer<String> virtualConsumer() {
			return message -> VIRTUAL_CONSUMER_THREAD.complete(Thread.currentThread());
		}

		@Bean
		Consumer<String> platformConsumer() {
			return message -> PLATFORM_CONSUMER_THREAD.complete(Thread.currentThread());
		}

	}

}
