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

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.cloud.stream.binder.RateLimitAwareRetryTemplate;
import org.springframework.cloud.stream.binder.RateLimitedException;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.integration.amqp.inbound.AmqpInboundChannelAdapter;
import org.springframework.integration.channel.DirectChannel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * @author Chetan Marisetty
 */
class RabbitRateLimitAdapterTests {

	@Test
	void rateLimitedDeliveryIsRetriedWithoutRecovery() throws Exception {
		SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(mock(ConnectionFactory.class));
		AmqpInboundChannelAdapter adapter = new AmqpInboundChannelAdapter(container);
		DirectChannel out = new DirectChannel();
		AtomicInteger invocations = new AtomicInteger();
		out.subscribe(m -> {
			if (invocations.incrementAndGet() <= 3) {
				throw new RateLimitedException(Duration.ofMillis(20));
			}
		});
		AtomicInteger recovered = new AtomicInteger();
		adapter.setOutputChannel(out);
		adapter.setRetryTemplate(new RateLimitAwareRetryTemplate(
				new RetryTemplate(RetryPolicy.builder().maxRetries(1).delay(Duration.ofMillis(1)).build())));
		adapter.setRecoveryCallback((context, cause) -> {
			recovered.incrementAndGet();
			return null;
		});
		adapter.setBeanFactory(new DefaultListableBeanFactory());
		adapter.afterPropertiesSet();

		((ChannelAwareMessageListener) container.getMessageListener())
				.onMessage(new Message("foo".getBytes(), new MessageProperties()), mock(Channel.class));

		assertThat(invocations.get()).isEqualTo(4);
		assertThat(recovered.get()).isZero();
	}

}
