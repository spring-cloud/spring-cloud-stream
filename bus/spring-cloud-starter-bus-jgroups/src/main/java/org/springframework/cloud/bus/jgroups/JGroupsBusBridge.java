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
import java.util.Arrays;
import java.util.function.Consumer;

import org.jgroups.BytesMessage;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.Receiver;

import tools.jackson.databind.ObjectMapper;

import org.springframework.cloud.bus.BusBridge;
import org.springframework.cloud.bus.event.RemoteApplicationEvent;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.messaging.support.MessageBuilder;

public class JGroupsBusBridge implements BusBridge {

	private final JChannel channel;

	private final ObjectMapper objectMapper;

	private final MessageConverter eventConverter;

	public JGroupsBusBridge(JGroupsBusProperties properties, ObjectMapper objectMapper,
			Consumer<RemoteApplicationEvent> eventConsumer, JGroupsChannelFactory channelFactory) {
		this(properties, objectMapper, null, eventConsumer, channelFactory);
	}

	/**
	 * Create a bridge that reads received events with the given converter.
	 * @param properties the JGroups bus properties
	 * @param objectMapper the mapper used to write sent events, and to read received
	 * events when no converter is given
	 * @param eventConverter the converter used to read received events, typically the
	 * {@code busJsonConverter} bean that knows the remote event subtypes (including
	 * those found by {@code @RemoteApplicationEventScan}), may be {@code null}
	 * @param eventConsumer the consumer of received events
	 * @param channelFactory the factory of the JGroups channel
	 */
	public JGroupsBusBridge(JGroupsBusProperties properties, ObjectMapper objectMapper,
			MessageConverter eventConverter, Consumer<RemoteApplicationEvent> eventConsumer,
			JGroupsChannelFactory channelFactory) {
		try {
			this.objectMapper = objectMapper;
			this.eventConverter = eventConverter;
			this.channel = channelFactory.create();
			this.channel.setReceiver(new Receiver() {
				@Override
				public void receive(Message message) {
					try {
						eventConsumer.accept(readEvent(message));
					}
					catch (Exception ex) {
						throw new IllegalStateException("Unable to receive event from JGroups", ex);
					}
				}
			});
			this.channel.connect(properties.getClusterName());
		}
		catch (Exception ex) {
			throw new IllegalStateException("Unable to initialize JGroups channel", ex);
		}
	}

	private RemoteApplicationEvent readEvent(Message message) {
		byte[] payload = Arrays.copyOfRange(message.getArray(), message.getOffset(),
				message.getOffset() + message.getLength());
		if (this.eventConverter == null) {
			return this.objectMapper.readValue(new String(payload, StandardCharsets.UTF_8),
					RemoteApplicationEvent.class);
		}
		Object event = this.eventConverter.fromMessage(MessageBuilder.withPayload(payload).build(),
				RemoteApplicationEvent.class);
		if (!(event instanceof RemoteApplicationEvent remoteEvent)) {
			throw new IllegalStateException("Unable to convert received payload to a RemoteApplicationEvent");
		}
		return remoteEvent;
	}

	@Override
	public void send(RemoteApplicationEvent event) {
		try {
			byte[] payload = this.objectMapper.writeValueAsBytes(event);
			this.channel.send(new BytesMessage(null, payload));
		}
		catch (Exception ex) {
			throw new IllegalStateException("Unable to send event over JGroups", ex);
		}
	}

	public void close() {
		this.channel.close();
	}

}
