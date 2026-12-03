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

package org.springframework.cloud.stream.binder.test;

import org.junit.jupiter.api.Test;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.messaging.Message;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Tests for {@link StreamBridge#sendToBinding(String, Object)} (GH-3152).
 *
 * @author Oleg Zhurakousky
 */
class StreamBridgeSendToBindingTests {

	@Test
	void sendToBindingUsesDestinationOfConfiguredBinding() {
		try (ConfigurableApplicationContext context = new SpringApplicationBuilder(
				TestChannelBinderConfiguration.getCompleteConfiguration(EmptyConfiguration.class))
				.web(WebApplicationType.NONE).run("--spring.jmx.enabled=false",
						"--spring.cloud.stream.bindings.myBinding.destination=testQueue")) {

			StreamBridge streamBridge = context.getBean(StreamBridge.class);
			OutputDestination outputDestination = context.getBean(OutputDestination.class);

			assertThat(streamBridge.sendToBinding("myBinding", "foo")).isTrue();

			Message<byte[]> received = outputDestination.receive(1000, "testQueue");
			assertThat(new String(received.getPayload())).isEqualTo("foo");
		}
	}

	@Test
	void sendToBindingFailsForUnknownBinding() {
		try (ConfigurableApplicationContext context = new SpringApplicationBuilder(
				TestChannelBinderConfiguration.getCompleteConfiguration(EmptyConfiguration.class))
				.web(WebApplicationType.NONE).run("--spring.jmx.enabled=false")) {

			StreamBridge streamBridge = context.getBean(StreamBridge.class);

			assertThatExceptionOfType(IllegalArgumentException.class)
					.isThrownBy(() -> streamBridge.sendToBinding("noSuchBinding", "foo"))
					.withMessageContaining("noSuchBinding");
		}
	}

	@EnableAutoConfiguration
	static class EmptyConfiguration {

	}

}
