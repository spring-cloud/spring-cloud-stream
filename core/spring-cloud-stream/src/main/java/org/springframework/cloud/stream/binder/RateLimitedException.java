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

import org.springframework.lang.Nullable;
import org.springframework.util.Assert;

/**
 * Exception a consumer function can throw to signal that a downstream service rate-limited
 * the call (for example an HTTP 429 with a {@code Retry-After} header).
 * <p>
 * When binder retry is enabled ({@code maxAttempts > 1}), the binder waits for
 * {@link #getRetryAfter()} and redelivers the message without counting the attempt against
 * {@code maxAttempts} and without sending it to the DLQ. The exception is also detected when
 * it is the cause (at any depth) of the exception that reaches the binder.
 *
 * @author Chetan Marisetty
 * @since 5.1.1
 */
public class RateLimitedException extends RuntimeException {

	private final Duration retryAfter;

	/**
	 * Create an instance with the delay after which the message should be redelivered.
	 * @param retryAfter the delay; must not be null or negative
	 */
	public RateLimitedException(Duration retryAfter) {
		this(retryAfter, "Rate limited; retry after " + retryAfter, null);
	}

	/**
	 * Create an instance with the delay and a message.
	 * @param retryAfter the delay; must not be null or negative
	 * @param message the message
	 */
	public RateLimitedException(Duration retryAfter, String message) {
		this(retryAfter, message, null);
	}

	/**
	 * Create an instance with the delay, a message and a cause.
	 * @param retryAfter the delay; must not be null or negative
	 * @param message the message
	 * @param cause the cause, e.g. the client exception carrying the 429
	 */
	public RateLimitedException(Duration retryAfter, String message, @Nullable Throwable cause) {
		super(message, cause);
		Assert.notNull(retryAfter, "'retryAfter' must not be null");
		Assert.isTrue(!retryAfter.isNegative(), "'retryAfter' must not be negative");
		this.retryAfter = retryAfter;
	}

	/**
	 * Return the delay after which the message should be redelivered.
	 * @return the delay
	 */
	public Duration getRetryAfter() {
		return this.retryAfter;
	}

	/**
	 * Find a {@link RateLimitedException} in the given throwable or its cause chain.
	 * @param throwable the throwable to inspect
	 * @return the first {@link RateLimitedException} found, or {@code null}
	 */
	@Nullable
	public static RateLimitedException find(@Nullable Throwable throwable) {
		Throwable current = throwable;
		int depth = 0;
		while (current != null && depth++ < 32) {
			if (current instanceof RateLimitedException rateLimited) {
				return rateLimited;
			}
			Throwable cause = current.getCause();
			current = (cause == current) ? null : cause;
		}
		return null;
	}

}
