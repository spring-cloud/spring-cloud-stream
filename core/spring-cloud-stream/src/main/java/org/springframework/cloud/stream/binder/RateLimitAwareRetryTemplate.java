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
import java.util.function.Supplier;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.core.retry.Retryable;
import org.springframework.util.Assert;

/**
 * A {@link RetryTemplate} that delegates to another {@link RetryTemplate} but handles a
 * {@link RateLimitedException} (thrown directly or as a cause) by waiting for
 * {@link RateLimitedException#getRetryAfter()} and invoking the target again within the
 * same delegate attempt. Rate-limited invocations are therefore not counted by the
 * delegate's {@link RetryPolicy} and never trigger its recovery (e.g. the DLQ).
 * <p>
 * If the waiting thread is interrupted, the interrupt flag is restored and the
 * {@link RateLimitedException} is propagated to the delegate, which handles it like any
 * other failure.
 *
 * @author Chetan Marisetty
 * @since 5.1.1
 */
public class RateLimitAwareRetryTemplate extends RetryTemplate {

	private static final Log logger = LogFactory.getLog(RateLimitAwareRetryTemplate.class);

	private final RetryTemplate delegate;

	/**
	 * Create an instance that delegates to the given template.
	 * @param delegate the template whose retry policy and listener apply to non rate-limit failures
	 */
	public RateLimitAwareRetryTemplate(RetryTemplate delegate) {
		Assert.notNull(delegate, "'delegate' must not be null");
		this.delegate = delegate;
		// Mirror the delegate's policy and listener in the inherited fields for reflective inspection.
		super.setRetryPolicy(delegate.getRetryPolicy());
		super.setRetryListener(delegate.getRetryListener());
	}

	/**
	 * Return the delegate template.
	 * @return the delegate
	 */
	public RetryTemplate getDelegate() {
		return this.delegate;
	}

	@Override
	public RetryPolicy getRetryPolicy() {
		return this.delegate.getRetryPolicy();
	}

	@Override
	public RetryListener getRetryListener() {
		return this.delegate.getRetryListener();
	}

	@Override
	public <R> R execute(Retryable<R> retryable) throws RetryException {
		return this.delegate.execute(new RateLimitAwareRetryable<>(retryable));
	}

	@Override
	public <R> R invoke(Supplier<R> retryable) {
		return this.delegate.invoke(() -> {
			try {
				return honorRateLimits(retryable::get);
			}
			catch (RuntimeException | Error ex) {
				throw ex;
			}
			catch (Throwable ex) {
				// cannot happen: a Supplier only throws unchecked exceptions
				throw new IllegalStateException(ex);
			}
		});
	}

	@Override
	public void invoke(Runnable retryable) {
		invoke(() -> {
			retryable.run();
			return null;
		});
	}

	private static <R> R honorRateLimits(Retryable<R> target) throws Throwable {
		while (true) {
			try {
				return target.execute();
			}
			catch (Throwable ex) {
				RateLimitedException rateLimited = RateLimitedException.find(ex);
				if (rateLimited == null) {
					throw ex;
				}
				Duration retryAfter = rateLimited.getRetryAfter();
				if (logger.isDebugEnabled()) {
					logger.debug("Rate limited, redelivering after " + retryAfter
							+ " without counting the attempt: " + rateLimited.getMessage());
				}
				try {
					Thread.sleep(retryAfter.toMillis());
				}
				catch (InterruptedException interrupted) {
					Thread.currentThread().interrupt();
					throw ex;
				}
			}
		}
	}

	private static final class RateLimitAwareRetryable<R> implements Retryable<R> {

		private final Retryable<R> target;

		RateLimitAwareRetryable(Retryable<R> target) {
			this.target = target;
		}

		@Override
		public R execute() throws Throwable {
			return honorRateLimits(this.target);
		}

		@Override
		public String getName() {
			return this.target.getName();
		}

	}

}
