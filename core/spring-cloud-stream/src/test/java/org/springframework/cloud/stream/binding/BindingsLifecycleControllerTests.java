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

package org.springframework.cloud.stream.binding;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.cloud.stream.binder.Binding;
import org.springframework.cloud.stream.binder.DefaultBinding;
import org.springframework.cloud.stream.config.BinderProperties;
import org.springframework.cloud.stream.config.BindingProperties;
import org.springframework.cloud.stream.config.BindingServiceProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link BindingsLifecycleController}.
 *
 * @author Oleg Zhurakousky
 * @author Oleksii Fenin
 */
class BindingsLifecycleControllerTests {

	@Test
	@SuppressWarnings("unchecked")
	void queryStatesSerializesSpelExpressionsAsStrings() {
		InputBindingLifecycle input = mock(InputBindingLifecycle.class);
		OutputBindingLifecycle output = mock(OutputBindingLifecycle.class);
		Binding<?> binding = new Binding<>() {
			@Override
			public void unbind() {
			}

			@Override
			public boolean isInput() {
				return false;
			}

			@Override
			public String getBindingName() {
				return "foo-out-0";
			}

			@Override
			public <P> P getExtension() {
				return (P) new Props();
			}
		};
		ReflectionTestUtils.setField(input, "inputBindings", List.of());
		ReflectionTestUtils.setField(output, "outputBindings", List.of(binding));

		BindingsLifecycleController controller = new BindingsLifecycleController(List.of(input), List.of(output));
		List<Map<String, Object>> states = controller.queryStates();

		Map<String, Object> extension = (Map<String, Object>) states.get(0).get("extension");
		assertThat(extension.get("delayExpression")).isEqualTo("30000");
		assertThat(extension.get("routingKeyExpression")).isEqualTo("headers['rk']");
	}

	@Test
	void queryTopologyTakesDestinationGroupAndBinderTypeFromConfiguration() {
		InputBindingLifecycle input = mock(InputBindingLifecycle.class);
		OutputBindingLifecycle output = mock(OutputBindingLifecycle.class);
		// named after the binding rather than the destination, as the Kafka Streams binder does
		Binding<?> inputBinding = new DefaultBinding<>("process-in-0", "pricing", new Object(), null) {
			@Override
			public String getBinderName() {
				return "west";
			}

			@Override
			public String getBinderType() {
				return "west";
			}
		};
		Binding<?> outputBinding = new DefaultBinding<>("process-out-0", "application-id", new Object(), null);
		ReflectionTestUtils.setField(input, "inputBindings", List.of(inputBinding));
		ReflectionTestUtils.setField(output, "outputBindings", List.of(outputBinding));

		BindingServiceProperties bindingServiceProperties = new BindingServiceProperties();
		BindingProperties inputProperties = new BindingProperties();
		inputProperties.setDestination("orders");
		inputProperties.setGroup("pricing");
		inputProperties.setContentType("text/plain");
		BindingProperties outputProperties = new BindingProperties();
		outputProperties.setDestination("totals");
		bindingServiceProperties.setBindings(Map.of("process-in-0", inputProperties, "process-out-0", outputProperties));
		BinderProperties west = new BinderProperties();
		west.setType("kafka");
		bindingServiceProperties.setBinders(Map.of("west", west));
		ApplicationContext context = mock(ApplicationContext.class);
		given(context.getBean(BindingServiceProperties.class)).willReturn(bindingServiceProperties);
		given(context.getBeansOfType(Bindable.class, false, false)).willReturn(Map.of());

		BindingsLifecycleController controller = new BindingsLifecycleController(List.of(input), List.of(output));
		controller.setApplicationContext(context);

		assertThat(controller.queryTopology()).containsExactly(
				new BindingTopology("process-in-0", BindingTopology.INPUT, "orders", "pricing", "west", "kafka",
						"text/plain", null),
				new BindingTopology("process-out-0", BindingTopology.OUTPUT, "totals", null, null, null,
						"application/json", null));
	}

	public static class Props {

		private final org.springframework.expression.Expression delayExpression =
				new SpelExpressionParser().parseExpression("30000");

		private final org.springframework.expression.Expression routingKeyExpression =
				new SpelExpressionParser().parseExpression("headers['rk']");

		public org.springframework.expression.Expression getDelayExpression() {
			return this.delayExpression;
		}

		public org.springframework.expression.Expression getRoutingKeyExpression() {
			return this.routingKeyExpression;
		}

	}

}
