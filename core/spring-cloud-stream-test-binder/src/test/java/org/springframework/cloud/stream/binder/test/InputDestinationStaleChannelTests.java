/*
 * Copyright 2017-present the original author or authors.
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

package org.springframework.cloud.stream.binder.test;

import org.junit.jupiter.api.Test;

import org.springframework.integration.channel.DirectChannel;
import org.springframework.messaging.SubscribableChannel;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that {@link AbstractDestination} does not accumulate stale duplicate channel
 * entries when a channel with the same bean name is provisioned more than once, for
 * example because a Spring test {@code ApplicationContext} was recreated or paused and
 * resumed in the same JVM and re-provisioned a binding that already existed under a
 * previous registration.
 *
 * @author Mattia Gualtieri
 */
class InputDestinationStaleChannelTests {

	@Test
	void reRegisteringChannelWithSameNameReplacesStaleEntry() {
		InputDestination destination = new InputDestination();

		DirectChannel firstChannel = new DirectChannel();
		firstChannel.setBeanName("myFunction-in-0.destination");
		destination.setChannel(firstChannel);

		DirectChannel secondChannel = new DirectChannel();
		secondChannel.setBeanName("myFunction-in-0.destination");
		destination.setChannel(secondChannel);

		SubscribableChannel resolved = destination.getChannelByName("myFunction-in-0");

		assertThat(resolved).isSameAs(secondChannel);
		assertThat(resolved).isNotSameAs(firstChannel);
		assertThat(destination.getChannel(0)).isSameAs(secondChannel);
	}

	@Test
	void distinctChannelNamesAreBothRetained() {
		InputDestination destination = new InputDestination();

		DirectChannel channelA = new DirectChannel();
		channelA.setBeanName("functionA-in-0.destination");
		destination.setChannel(channelA);

		DirectChannel channelB = new DirectChannel();
		channelB.setBeanName("functionB-in-0.destination");
		destination.setChannel(channelB);

		assertThat(destination.getChannelByName("functionA-in-0")).isSameAs(channelA);
		assertThat(destination.getChannelByName("functionB-in-0")).isSameAs(channelB);
	}

}
