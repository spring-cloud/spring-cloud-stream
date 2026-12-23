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

package org.springframework.cloud.stream.binder.rabbit;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareBatchMessageListener;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitProperties;
import org.springframework.cloud.stream.binder.BinderHeaders;
import org.springframework.cloud.stream.binder.ExtendedConsumerProperties;
import org.springframework.cloud.stream.binder.rabbit.properties.RabbitConsumerProperties;
import org.springframework.cloud.stream.provisioning.ConsumerDestination;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.integration.amqp.inbound.AmqpInboundChannelAdapter;
import org.springframework.integration.channel.QueueChannel;

import static org.assertj.core.api.Assertions.assertThat;

class RabbitBatchHeaderTests {

	@Test
	void rabbitBatchUsesTheBinderHeader() throws Exception {
		try (var context = new GenericApplicationContext()) {
			var connectionFactory = new CachingConnectionFactory();
			context.registerBean(CachingConnectionFactory.class, () -> connectionFactory);
			context.refresh();
			var binder = new RabbitMessageChannelBinder(connectionFactory, new RabbitProperties(), null);
			binder.setApplicationContext(context);
			binder.afterPropertiesSet();

			var extension = new RabbitConsumerProperties();
			extension.setEnableBatching(true);
			var properties = new ExtendedConsumerProperties<>(extension);
			properties.setBatchMode(true);
			properties.populateBindingName("batch-in-0");

			ConsumerDestination destination = () -> "batch-headers";
			var adapter = (AmqpInboundChannelAdapter) binder.createConsumerEndpoint(destination, "group", properties);
			var output = new QueueChannel();
			adapter.setOutputChannel(output);
			adapter.afterPropertiesSet();
			var listener = TestUtils.getPropertyValue(adapter, "messageListenerContainer.messageListener",
					ChannelAwareBatchMessageListener.class);

			listener.onMessageBatch(List.of(message("one"), message("two")), null);

			var batch = output.receive(0);
			assertThat(batch).isNotNull();
			assertThat(batch.getHeaders()).containsKey(BinderHeaders.BATCH_HEADERS)
					.doesNotContainKey(AmqpInboundChannelAdapter.CONSOLIDATED_HEADERS);
			var headers = (List<?>) batch.getHeaders().get(BinderHeaders.BATCH_HEADERS);
			assertThat(headers.stream().map(header -> ((Map<?, ?>) header).get("sample").toString()).toList())
					.containsExactly("one", "two");
		}
	}

	private static Message message(String value) {
		var properties = new MessageProperties();
		properties.setHeader("sample", value);
		return new Message(new byte[] { 1 }, properties);
	}

}
