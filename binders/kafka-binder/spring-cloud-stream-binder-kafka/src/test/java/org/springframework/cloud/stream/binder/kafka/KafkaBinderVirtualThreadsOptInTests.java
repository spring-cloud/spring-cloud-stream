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
 * Verifies that the {@code virtualThreads} consumer property can opt a binding
 * into virtual threads when {@code spring.threads.virtual.enabled} is not set.
 *
 * @since 5.1.1
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
	"spring.cloud.function.definition=optInConsumer;defaultConsumer",
	"spring.cloud.stream.bindings.optInConsumer-in-0.destination=vt-optin-topic",
	"spring.cloud.stream.bindings.optInConsumer-in-0.group=vt-optin-group",
	"spring.cloud.stream.bindings.defaultConsumer-in-0.destination=vt-platform-topic",
	"spring.cloud.stream.bindings.defaultConsumer-in-0.group=vt-platform-group",
	"spring.cloud.stream.kafka.bindings.optInConsumer-in-0.consumer.virtual-threads=true"
})
@EmbeddedKafka
@DirtiesContext
@EnabledForJreRange(min = JRE.JAVA_21)
class KafkaBinderVirtualThreadsOptInTests {

	static final CompletableFuture<Thread> OPT_IN_CONSUMER_THREAD = new CompletableFuture<>();

	static final CompletableFuture<Thread> DEFAULT_CONSUMER_THREAD = new CompletableFuture<>();

	@Autowired
	private StreamBridge streamBridge;

	@Test
	void bindingCanOptInWhenGlobalSettingIsOff() throws Exception {
		this.streamBridge.send("vt-optin-topic", "hello");
		this.streamBridge.send("vt-platform-topic", "hello");

		Thread optInThread = OPT_IN_CONSUMER_THREAD.get(30, TimeUnit.SECONDS);
		Thread defaultThread = DEFAULT_CONSUMER_THREAD.get(30, TimeUnit.SECONDS);

		assertThat(isVirtual(optInThread)).isTrue();
		assertThat(optInThread.getName()).startsWith("vt-optin-topic.vt-optin-group-");

		assertThat(isVirtual(defaultThread)).isFalse();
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
		Consumer<String> optInConsumer() {
			return message -> OPT_IN_CONSUMER_THREAD.complete(Thread.currentThread());
		}

		@Bean
		Consumer<String> defaultConsumer() {
			return message -> DEFAULT_CONSUMER_THREAD.complete(Thread.currentThread());
		}

	}

}
