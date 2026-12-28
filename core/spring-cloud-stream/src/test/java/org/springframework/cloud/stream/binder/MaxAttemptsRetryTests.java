package org.springframework.cloud.stream.binder;

import org.junit.jupiter.api.Test;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryTemplate;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

class MaxAttemptsRetryTests {

	@Test
	void maxAttemptsShouldNotExceedConfiguredAttempts() {

		ConsumerProperties props = new ConsumerProperties();
		props.setMaxAttempts(2);

		TestBinder binder = new TestBinder();

		RetryTemplate retryTemplate = binder.buildRetryTemplate(props);

		AtomicInteger attempts = new AtomicInteger();

		try {
			retryTemplate.execute(() -> {
				attempts.incrementAndGet();
				throw new RuntimeException("fail");
			});
		} catch (Exception ignored) {
		}

		assertThat(attempts.get()).isEqualTo(2);
	}

	@Test
	void unlistedExceptionIsRetriedByDefault() {
		ConsumerProperties properties = new ConsumerProperties();
		properties.getRetryableExceptions().put(IllegalStateException.class, true);
		properties.getRetryableExceptions().put(IllegalArgumentException.class, false);

		assertThat(attempts(properties, new IllegalStateException())).isEqualTo(3);
		assertThat(attempts(properties, new IllegalArgumentException())).isEqualTo(1);
		assertThat(attempts(properties, new UnsupportedOperationException())).isEqualTo(3);
	}

	@Test
	void unlistedExceptionIsNotRetriedWhenDefaultRetryableIsFalse() {
		ConsumerProperties properties = new ConsumerProperties();
		properties.setDefaultRetryable(false);
		properties.getRetryableExceptions().put(IllegalArgumentException.class, false);

		assertThat(attempts(properties, new IllegalArgumentException())).isEqualTo(1);
		assertThat(attempts(properties, new UnsupportedOperationException())).isEqualTo(1);

		properties.getRetryableExceptions().put(IllegalStateException.class, true);

		assertThat(attempts(properties, new IllegalStateException())).isEqualTo(3);
		assertThat(attempts(properties, new UnsupportedOperationException())).isEqualTo(1);
	}

	private static int attempts(ConsumerProperties properties, RuntimeException failure) {
		properties.setBackOffInitialInterval(1);
		RetryTemplate retryTemplate = new TestBinder().buildRetryTemplate(properties);
		AtomicInteger attempts = new AtomicInteger();
		assertThatExceptionOfType(RetryException.class).isThrownBy(() -> retryTemplate.execute(() -> {
			attempts.incrementAndGet();
			throw failure;
		}));
		return attempts.get();
	}

	static class TestBinder extends AbstractBinder<Object, ConsumerProperties, ProducerProperties> {

		@Override
		protected Binding<Object> doBindConsumer(String name, String group, Object inboundBindTarget,
												 ConsumerProperties consumerProperties) {
			return null;
		}

		@Override
		protected Binding<Object> doBindProducer(String name, Object outboundBindTarget,
												 ProducerProperties producerProperties) {
			return null;
		}
	}
}
