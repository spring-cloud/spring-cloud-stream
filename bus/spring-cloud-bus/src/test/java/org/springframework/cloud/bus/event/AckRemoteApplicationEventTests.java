/*
 * Copyright 2012-present the original author or authors.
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

package org.springframework.cloud.bus.event;

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.cloud.bus.jackson.SubtypeModule;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link AckRemoteApplicationEvent}.
 */
public class AckRemoteApplicationEventTests {

	static final AtomicBoolean initialized = new AtomicBoolean();

	private final ObjectMapper mapper = JsonMapper.builder()
		.addModule(new SubtypeModule(AckRemoteApplicationEvent.class))
		.build();

	@Test
	void deserializesKnownEventType() {
		AckRemoteApplicationEvent ack = deserialize(RefreshRemoteApplicationEvent.class.getName());
		assertThat(ack.getEvent()).isEqualTo(RefreshRemoteApplicationEvent.class);
	}

	@Test
	void unknownClassNameFallsBackToUnknownEvent() {
		AckRemoteApplicationEvent ack = deserialize("com.example.DoesNotExist");
		assertThat(ack.getEvent()).isEqualTo(UnknownRemoteApplicationEvent.class);
	}

	@Test
	void nonEventClassNameFallsBackToUnknownEvent() {
		AckRemoteApplicationEvent ack = deserialize(String.class.getName());
		assertThat(ack.getEvent()).isEqualTo(UnknownRemoteApplicationEvent.class);
	}

	@Test
	void eventClassIsNotInitialized() {
		AckRemoteApplicationEvent ack = deserialize(
				AckRemoteApplicationEventTests.class.getName() + "$StaticInitializer");
		assertThat(initialized).isFalse();
		assertThat(ack.getEvent()).isEqualTo(UnknownRemoteApplicationEvent.class);
	}

	private AckRemoteApplicationEvent deserialize(String eventName) {
		AckRemoteApplicationEvent source = new AckRemoteApplicationEvent(this, "foo",
				new PathDestinationFactory().getDestination(null), "bar", "123", RefreshRemoteApplicationEvent.class);
		String value = this.mapper.writeValueAsString(source)
			.replace("\"" + RefreshRemoteApplicationEvent.class.getName() + "\"", "\"" + eventName + "\"");
		return (AckRemoteApplicationEvent) this.mapper.readValue(value, RemoteApplicationEvent.class);
	}

	static class StaticInitializer {

		static {
			initialized.set(true);
		}

	}

}
