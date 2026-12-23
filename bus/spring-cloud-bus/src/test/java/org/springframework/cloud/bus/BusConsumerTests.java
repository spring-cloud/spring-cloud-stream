/*
 * Copyright 2012-present the original author or authors.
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

package org.springframework.cloud.bus;

import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.cloud.bus.event.AckRemoteApplicationEvent;
import org.springframework.cloud.bus.event.PathDestinationFactory;
import org.springframework.cloud.bus.event.RefreshRemoteApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * @author Vinicius Ribeiro
 */
public class BusConsumerTests {

	private final PathDestinationFactory destinationFactory = new PathDestinationFactory();

	private final ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);

	private final BusBridge bridge = mock(BusBridge.class);

	private final ServiceMatcher serviceMatcher = mock(ServiceMatcher.class);

	@Test
	public void whenAckSendFailsEventIsStillProcessedAndNoExceptionEscapes() {
		BusProperties properties = new BusProperties();
		properties.getAck().setEnabled(true);
		when(this.serviceMatcher.isForSelf(any())).thenReturn(true);
		when(this.serviceMatcher.isFromSelf(any())).thenReturn(false);
		when(this.serviceMatcher.getBusId()).thenReturn("foo");
		doThrow(new IllegalStateException("broker down")).when(this.bridge).send(isA(AckRemoteApplicationEvent.class));
		BusConsumer consumer = new BusConsumer(this.publisher, this.serviceMatcher,
				new StaticListableBeanFactory(Map.of("bridge", this.bridge)).getBeanProvider(BusBridge.class),
				properties, this.destinationFactory);
		RefreshRemoteApplicationEvent event = new RefreshRemoteApplicationEvent(this, "bar",
				this.destinationFactory.getDestination(null));

		assertThatCode(() -> consumer.accept(event)).doesNotThrowAnyException();

		verify(this.publisher).publishEvent(event);
		verify(this.publisher).publishEvent(isA(AckRemoteApplicationEvent.class));
	}

}
