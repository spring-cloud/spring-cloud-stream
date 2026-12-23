/*
 * Copyright 2023-present the original author or authors.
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

package org.springframework.cloud.stream.binder;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import tools.jackson.databind.ObjectMapper;
import jakarta.validation.constraints.NotNull;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.cloud.stream.provisioning.ConsumerDestination;
import org.springframework.cloud.stream.provisioning.ProducerDestination;
import org.springframework.cloud.stream.provisioning.ProvisioningProvider;
import org.springframework.context.Lifecycle;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.core.MessageProducer;
import org.springframework.integration.endpoint.MessageProducerSupport;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.SubscribableChannel;
import org.springframework.messaging.support.ExecutorSubscribableChannel;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Basic unit tests for {@link AbstractMessageChannelBinder}.
 *
 * @author Soby Chacko
 * @author Seonwoo Jung
 */
public class AbstractMessageChannelBinderTests {

	@Test
	@SuppressWarnings("unchecked")
	void serializeDurationOnObjectMapperInAMCB() throws Exception {

		AbstractMessageChannelBinder<?, ?, ?> binder = createBinderInstance();

		Field objectMapperField = ReflectionUtils.findField(AbstractMessageChannelBinder.class, "objectMapper");
		assertThat(objectMapperField).isNotNull();
		ReflectionUtils.makeAccessible(objectMapperField);
		final ObjectMapper objectMapper = (ObjectMapper) ReflectionUtils.getField(objectMapperField, binder);
		assertThat(objectMapper).isNotNull();

		Duration duration = Duration.ofHours(1);
		Map<String, Object> properties = Map.of("foo", duration);
		final Map<String, Object> convertedMap = objectMapper.convertValue(properties, Map.class);

		assertThat(convertedMap).isNotEmpty();
	}

	@Test
	@SuppressWarnings("unchecked")
	void serializeExpressionOnObjectMapperInAMCB() throws Exception {
		AbstractMessageChannelBinder<?, ?, ?> binder = createBinderInstance();

		Field objectMapperField = ReflectionUtils.findField(AbstractMessageChannelBinder.class, "objectMapper");
		assertThat(objectMapperField).isNotNull();
		ReflectionUtils.makeAccessible(objectMapperField);
		ObjectMapper objectMapper = (ObjectMapper) ReflectionUtils.getField(objectMapperField, binder);
		assertThat(objectMapper).isNotNull();

		Expression expression = new SpelExpressionParser().parseExpression("'routing.key'");
		Map<String, Object> properties = Map.of("routingKeyExpression", expression);
		Map<String, Object> convertedMap = objectMapper.convertValue(properties, Map.class);

		assertThat(convertedMap).containsEntry("routingKeyExpression", "'routing.key'");
	}

	@Test
	void additionalConfigurationPropertiesDefaultToEmptyMap() throws Exception {
		AbstractMessageChannelBinder<?, ?, ?> binder = createBinderInstance();

		assertThat(binder.doGetAdditionalConfigurationProperties("input")).isNotNull().isEmpty();
	}

	@Test
	void failedProducerBindReleasesHandlerAndErrorInfrastructure() throws Exception {
		TrackingMessageHandler handler = new TrackingMessageHandler();
		TestBinder binder = createTestBinder(handler, null);
		ProducerProperties producerProperties = new ProducerProperties();
		producerProperties.populateBindingName("output");
		producerProperties.setErrorChannelEnabled(true);
		String errorChannelName = binder.getBinderIdentity() + ".output.errors";

		// neither a SubscribableChannel nor a FluxMessageChannel
		MessageChannel outputChannel = (message, timeout) -> true;
		assertThatExceptionOfType(IllegalStateException.class)
			.isThrownBy(() -> binder.bindProducer("dest", outputChannel, producerProperties))
			.withMessageContaining("No capable binding targets found");

		assertThat(handler.started).isTrue();
		assertThat(handler.isRunning()).isFalse();
		assertThat(handler.destroyed).isTrue();
		assertThat(binder.getApplicationContext().getBeanFactory().containsSingleton(errorChannelName)).isFalse();

		TrackingMessageHandler secondHandler = new TrackingMessageHandler();
		binder.producerMessageHandler = secondHandler;
		DirectChannel validOutputChannel = new DirectChannel();
		validOutputChannel.setBeanName("output");
		Binding<MessageChannel> binding = binder.bindProducer("dest", validOutputChannel, producerProperties);
		assertThat(secondHandler.isRunning()).isTrue();
		binding.unbind();
	}

	@Test
	void failedConsumerBindReleasesErrorInfrastructure() throws Exception {
		TestBinder binder = createTestBinder(null, new IllegalStateException("endpoint failure"));
		ConsumerProperties consumerProperties = new ConsumerProperties();
		consumerProperties.populateBindingName("input");
		String errorChannelName = binder.getBinderIdentity() + ".input.errors";

		assertThatExceptionOfType(BinderException.class)
			.isThrownBy(() -> binder.bindConsumer("dest", "group", new DirectChannel(), consumerProperties))
			.withRootCauseInstanceOf(IllegalStateException.class);

		assertThat(binder.registeredConsumerErrorChannel).isTrue();
		assertThat(binder.getApplicationContext().containsBean(errorChannelName)).isFalse();
	}

	@Test
	void bindProducerAcceptsNonAbstractSubscribableChannel() throws Exception {
		TrackingMessageHandler handler = new TrackingMessageHandler();
		TestBinder binder = createTestBinder(handler, null);
		ProducerProperties producerProperties = new ProducerProperties();
		producerProperties.populateBindingName("output");

		AtomicBoolean subscribed = new AtomicBoolean();
		SubscribableChannel outputChannel = new SubscribableChannel() {

			@Override
			public boolean send(Message<?> message, long timeout) {
				return true;
			}

			@Override
			public boolean subscribe(MessageHandler messageHandler) {
				subscribed.set(true);
				return true;
			}

			@Override
			public boolean unsubscribe(MessageHandler messageHandler) {
				return true;
			}

		};

		Binding<MessageChannel> binding = binder.bindProducer("dest", outputChannel, producerProperties);
		assertThat(subscribed).isTrue();
		assertThat(handler.isRunning()).isTrue();

		binding.unbind();
		assertThat(handler.isRunning()).isFalse();
		assertThat(handler.destroyed).isTrue();
	}

	@Test
	void bindProducerAttachesCompanionForAbstractMessageChannel() throws Exception {
		TrackingMessageHandler handler = new TrackingMessageHandler();
		TestBinder binder = createTestBinder(handler, null);
		AtomicBoolean companionStarted = new AtomicBoolean();
		AtomicBoolean companionStopped = new AtomicBoolean();
		Lifecycle companion = new Lifecycle() {

			private boolean running;

			@Override
			public void start() {
				this.running = true;
				companionStarted.set(true);
			}

			@Override
			public void stop() {
				this.running = false;
				companionStopped.set(true);
			}

			@Override
			public boolean isRunning() {
				return this.running;
			}

		};
		((GenericApplicationContext) binder.getApplicationContext()).registerBean("output_spca", Lifecycle.class,
				() -> companion);

		DirectChannel outputChannel = new DirectChannel();
		outputChannel.setBeanName("output");
		Binding<MessageChannel> binding = binder.bindProducer("dest", outputChannel, new ProducerProperties());

		binding.start();
		assertThat(companionStarted).isTrue();
		binding.stop();
		assertThat(companionStopped).isTrue();
		binding.unbind();
	}

	@Test
	void bindConsumerWithEmbeddedHeadersSupportsNonAbstractInterceptableChannel() throws Exception {
		TestBinder binder = createTestBinder(null, null);
		ConsumerProperties consumerProperties = new ConsumerProperties();
		consumerProperties.setHeaderMode(HeaderMode.embeddedHeaders);

		ExecutorSubscribableChannel inputChannel = new ExecutorSubscribableChannel();
		Binding<MessageChannel> binding = binder.bindConsumer("dest", "group", inputChannel, consumerProperties);

		assertThat(inputChannel.getInterceptors()).hasSize(1);
		assertThat(binder.createConsumerEndpointCalled).isTrue();
		binding.unbind();
	}

	@Test
	void bindConsumerWithEmbeddedHeadersFailsEarlyForNonInterceptableChannel() throws Exception {
		TestBinder binder = createTestBinder(null, null);
		ConsumerProperties consumerProperties = new ConsumerProperties();
		consumerProperties.setHeaderMode(HeaderMode.embeddedHeaders);

		MessageChannel inputChannel = (message, timeout) -> true;
		assertThatExceptionOfType(BinderException.class)
			.isThrownBy(() -> binder.bindConsumer("dest", "group", inputChannel, consumerProperties))
			.havingCause()
			.isInstanceOf(IllegalStateException.class)
			.withMessageContaining("InterceptableChannel");

		assertThat(binder.createConsumerEndpointCalled).isFalse();
	}

	private static TestBinder createTestBinder(MessageHandler producerMessageHandler,
			RuntimeException consumerEndpointFailure) throws Exception {
		TestBinder binder = new TestBinder(producerMessageHandler, consumerEndpointFailure);
		GenericApplicationContext applicationContext = new GenericApplicationContext();
		applicationContext.refresh();
		binder.setApplicationContext(applicationContext);
		binder.onInit();
		return binder;
	}

	@NotNull
	private static AbstractMessageChannelBinder<?, ?, ?> createBinderInstance() throws Exception {
		AbstractMessageChannelBinder<?, ?, ?> binder = new AbstractMessageChannelBinder<>(null, null) {
			@Override
			protected MessageHandler createProducerMessageHandler(ProducerDestination destination, ProducerProperties producerProperties, MessageChannel errorChannel) {
				return null;
			}

			@Override
			protected MessageProducer createConsumerEndpoint(ConsumerDestination destination, String group, ConsumerProperties properties) {
				return null;
			}
		};
		final GenericApplicationContext applicationContext = new GenericApplicationContext();
		applicationContext.refresh();
		binder.setApplicationContext(applicationContext);
		binder.onInit();
		return binder;
	}
	private static final class TestBinder extends AbstractMessageChannelBinder<ConsumerProperties, ProducerProperties,
			ProvisioningProvider<ConsumerProperties, ProducerProperties>> {

		private MessageHandler producerMessageHandler;

		private final RuntimeException consumerEndpointFailure;

		private boolean registeredConsumerErrorChannel;

		private boolean createConsumerEndpointCalled;

		TestBinder(MessageHandler producerMessageHandler, RuntimeException consumerEndpointFailure) {
			super(null, new ProvisioningProvider<>() {

				@Override
				public ProducerDestination provisionProducerDestination(String name, ProducerProperties properties) {
					return new TestDestination(name);
				}

				@Override
				public ConsumerDestination provisionConsumerDestination(String name, String group,
						ConsumerProperties properties) {
					return new TestDestination(name);
				}

			});
			this.producerMessageHandler = producerMessageHandler;
			this.consumerEndpointFailure = consumerEndpointFailure;
		}

		@Override
		protected MessageHandler createProducerMessageHandler(ProducerDestination destination,
				ProducerProperties producerProperties, MessageChannel errorChannel) {
			return this.producerMessageHandler;
		}

		@Override
		protected MessageProducer createConsumerEndpoint(ConsumerDestination destination, String group,
				ConsumerProperties properties) {
			this.createConsumerEndpointCalled = true;
			ErrorInfrastructure errorInfrastructure = registerErrorInfrastructure(destination, group, properties);
			this.registeredConsumerErrorChannel = errorInfrastructure.getErrorChannel() != null
					&& getApplicationContext().containsBean(errorsBaseName(destination, group, properties));
			MessageProducerSupport endpoint = new MessageProducerSupport() {

				@Override
				protected void onInit() {
					if (TestBinder.this.consumerEndpointFailure != null) {
						throw TestBinder.this.consumerEndpointFailure;
					}
				}

			};
			endpoint.setBeanFactory(getApplicationContext());
			return endpoint;
		}

	}

	private record TestDestination(String name) implements ProducerDestination, ConsumerDestination {

		@Override
		public String getName() {
			return this.name;
		}

		@Override
		public String getNameForPartition(int partition) {
			return this.name;
		}

	}

	private static final class TrackingMessageHandler implements MessageHandler, Lifecycle, DisposableBean {

		private volatile boolean running;

		private volatile boolean started;

		private volatile boolean destroyed;

		@Override
		public void handleMessage(Message<?> message) {
		}

		@Override
		public void start() {
			this.running = true;
			this.started = true;
		}

		@Override
		public void stop() {
			this.running = false;
		}

		@Override
		public boolean isRunning() {
			return this.running;
		}

		@Override
		public void destroy() {
			this.destroyed = true;
		}

	}
}
