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

package org.springframework.cloud.stream.binder;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.messaging.MessagingException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * @author Chetan Marisetty
 */
class RateLimitAwareRetryTemplateTests {

	private static RetryTemplate binderTemplate(int maxAttempts) {
		ConsumerProperties props = new ConsumerProperties();
		props.setMaxAttempts(maxAttempts);
		props.setBackOffInitialInterval(1);
		props.setBackOffMaxInterval(1);
		return new TestBinder().buildRateLimitAwareRetryTemplate(props);
	}

	@Test
	void rateLimitedAttemptsAreNotCountedAndRedeliveredAfterDelay() throws Exception {
		RetryTemplate template = binderTemplate(2);
		AtomicInteger invocations = new AtomicInteger();
		long start = System.nanoTime();

		String result = template.execute(() -> {
			if (invocations.incrementAndGet() <= 3) {
				// wrapped, as the binder sees it after Spring Integration dispatch
				throw new MessagingException("dispatch failed",
						new RateLimitedException(Duration.ofMillis(50), "429"));
			}
			return "ok";
		});

		assertThat(result).isEqualTo("ok");
		assertThat(invocations.get()).isEqualTo(4);
		assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isGreaterThanOrEqualTo(150);
	}

	@Test
	void ordinaryFailuresAreStillCounted() {
		RetryTemplate template = binderTemplate(2);
		AtomicInteger invocations = new AtomicInteger();

		assertThatExceptionOfType(RetryException.class).isThrownBy(() -> template.execute(() -> {
			invocations.incrementAndGet();
			throw new IllegalStateException("boom");
		}));
		assertThat(invocations.get()).isEqualTo(2);
	}

	@Test
	void rateLimitThenOrdinaryFailuresCountsOnlyOrdinaryFailures() {
		RetryTemplate template = binderTemplate(2);
		AtomicInteger invocations = new AtomicInteger();

		assertThatExceptionOfType(RetryException.class).isThrownBy(() -> template.execute(() -> {
			if (invocations.incrementAndGet() == 1) {
				throw new RateLimitedException(Duration.ofMillis(10));
			}
			throw new IllegalStateException("boom");
		}));
		// 1 rate-limited (not counted) + 2 counted attempts
		assertThat(invocations.get()).isEqualTo(3);
	}

	@Test
	void customTemplateIsDelegatedToEvenWithoutRetries() throws Exception {
		RetryTemplate custom = new RetryTemplate(RetryPolicy.withMaxRetries(0));
		RateLimitAwareRetryTemplate template = new RateLimitAwareRetryTemplate(custom);
		AtomicInteger invocations = new AtomicInteger();

		String result = template.execute(() -> {
			if (invocations.incrementAndGet() == 1) {
				throw new RateLimitedException(Duration.ZERO);
			}
			return "ok";
		});

		assertThat(result).isEqualTo("ok");
		assertThat(invocations.get()).isEqualTo(2);
		assertThat(template.getDelegate()).isSameAs(custom);
		assertThat(template.getRetryPolicy()).isSameAs(custom.getRetryPolicy());
	}

	@Test
	void interruptedWaitFallsBackToNormalFailureHandling() {
		RateLimitAwareRetryTemplate template =
				new RateLimitAwareRetryTemplate(new RetryTemplate(RetryPolicy.withMaxRetries(0)));
		AtomicInteger invocations = new AtomicInteger();
		Thread.currentThread().interrupt();
		try {
			assertThatExceptionOfType(RetryException.class).isThrownBy(() -> template.execute(() -> {
				invocations.incrementAndGet();
				throw new RateLimitedException(Duration.ofSeconds(30));
			}));
			assertThat(invocations.get()).isEqualTo(1);
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
		}
		finally {
			Thread.interrupted(); // clear the flag for other tests
		}
	}

	@Test
	void retryAfterMustNotBeNegative() {
		assertThatIllegalArgumentException().isThrownBy(() -> new RateLimitedException(Duration.ofMillis(-1)));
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
