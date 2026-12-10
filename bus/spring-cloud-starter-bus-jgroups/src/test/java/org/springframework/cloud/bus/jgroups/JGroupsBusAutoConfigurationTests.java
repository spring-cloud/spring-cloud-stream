/*
 * Copyright 2015-present the original author or authors.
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

package org.springframework.cloud.bus.jgroups;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import org.jgroups.BytesMessage;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.Receiver;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.bus.BusBridge;
import org.springframework.cloud.bus.event.RefreshRemoteApplicationEvent;
import org.springframework.cloud.bus.event.RemoteApplicationEvent;
import org.springframework.cloud.bus.event.UnknownRemoteApplicationEvent;
import org.springframework.cloud.bus.jackson.BusJacksonAutoConfiguration;
import org.springframework.cloud.bus.jackson.RemoteApplicationEventScan;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class JGroupsBusAutoConfigurationTests {

	private final JChannel channel = mock(JChannel.class);

	private final List<RemoteApplicationEvent> received = new CopyOnWriteArrayList<>();

	private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
		.withPropertyValues("spring.cloud.bus.enabled=true")
		.withConfiguration(AutoConfigurations.of(BusJacksonAutoConfiguration.class, JGroupsBusAutoConfiguration.class))
		.withBean(ObjectMapper.class, () -> JsonMapper.builder().build())
		.withBean(Consumer.class, () -> (Consumer<RemoteApplicationEvent>) this.received::add)
		.withBean(JGroupsChannelFactory.class, () -> {
			JGroupsChannelFactory factory = mock(JGroupsChannelFactory.class);
			try {
				doReturn(this.channel).when(factory).create();
			}
			catch (Exception ex) {
				throw new IllegalStateException(ex);
			}
			return factory;
		});

	@Test
	void createsJGroupsBusBridge() {
		this.contextRunner.run(context -> assertThat(context).hasSingleBean(JGroupsBusBridge.class));
	}

	@Test
	void backsOffWhenBusBridgeAlreadyExists() {
		this.contextRunner.withBean(BusBridge.class, () -> mock(BusBridge.class))
			.run(context -> assertThat(context).doesNotHaveBean(JGroupsBusBridge.class));
	}

	@Test
	void roundTripsBuiltInEventWithPlainObjectMapper() {
		this.contextRunner.run(context -> {
			JGroupsBusBridge bridge = context.getBean(JGroupsBusBridge.class);
			bridge.send(new RefreshRemoteApplicationEvent(this, "app:1", (String) null));

			receive(sentPayload());

			assertThat(this.received).singleElement()
				.isInstanceOfSatisfying(RefreshRemoteApplicationEvent.class,
						event -> assertThat(event.getOriginService()).isEqualTo("app:1"));
		});
	}

	@Test
	void roundTripsCustomEventFromRemoteApplicationEventScan() {
		this.contextRunner.withUserConfiguration(CustomEventConfiguration.class).run(context -> {
			JGroupsBusBridge bridge = context.getBean(JGroupsBusBridge.class);
			bridge.send(new CustomRemoteApplicationEvent(this, "app:1", "hello"));

			receive(sentPayload());

			assertThat(this.received).singleElement()
				.isInstanceOfSatisfying(CustomRemoteApplicationEvent.class,
						event -> assertThat(event.getMessage()).isEqualTo("hello"));
		});
	}

	@Test
	void receivesUnknownEventTypeAsUnknownRemoteApplicationEvent() {
		this.contextRunner.run(context -> {
			receive("{\"type\":\"NoSuchRemoteApplicationEvent\",\"originService\":\"app:1\"}"
				.getBytes(StandardCharsets.UTF_8));

			assertThat(this.received).singleElement()
				.isInstanceOfSatisfying(UnknownRemoteApplicationEvent.class,
						event -> assertThat(event.getTypeInfo()).isEqualTo("NoSuchRemoteApplicationEvent"));
		});
	}

	private byte[] sentPayload() throws Exception {
		ArgumentCaptor<Message> message = ArgumentCaptor.forClass(Message.class);
		verify(this.channel).send(message.capture());
		return message.getValue().getArray();
	}

	private void receive(byte[] payload) {
		ArgumentCaptor<Receiver> receiver = ArgumentCaptor.forClass(Receiver.class);
		verify(this.channel).setReceiver(receiver.capture());
		receiver.getValue().receive(new BytesMessage(null, payload));
	}

	@Configuration(proxyBeanMethods = false)
	@RemoteApplicationEventScan(basePackageClasses = CustomRemoteApplicationEvent.class)
	static class CustomEventConfiguration {

	}

	@SuppressWarnings("serial")
	static class CustomRemoteApplicationEvent extends RemoteApplicationEvent {

		private String message;

		CustomRemoteApplicationEvent() {
		}

		CustomRemoteApplicationEvent(Object source, String originService, String message) {
			super(source, originService, DEFAULT_DESTINATION_FACTORY.getDestination(null));
			this.message = message;
		}

		public String getMessage() {
			return this.message;
		}

		public void setMessage(String message) {
			this.message = message;
		}

	}

}
