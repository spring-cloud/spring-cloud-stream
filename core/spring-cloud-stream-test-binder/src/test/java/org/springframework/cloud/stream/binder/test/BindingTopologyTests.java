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

package org.springframework.cloud.stream.binder.test;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.cloud.stream.binder.Binding;
import org.springframework.cloud.stream.binding.BindingTopology;
import org.springframework.cloud.stream.binding.BindingsLifecycleController;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link BindingsLifecycleController#queryTopology()} (GH-3380).
 *
 * @author Oleksii Fenin
 */
class BindingTopologyTests {

	@Test
	void describesFunctionBindingsAndDeclaredOutputBindings() {
		try (ConfigurableApplicationContext context = new SpringApplicationBuilder(
				TestChannelBinderConfiguration.getCompleteConfiguration(Functions.class))
				.web(WebApplicationType.NONE).run("--spring.jmx.enabled=false",
						"--spring.cloud.function.definition=uppercase;log",
						"--spring.cloud.stream.bindings.uppercase-in-0.destination=orders",
						"--spring.cloud.stream.bindings.uppercase-in-0.group=pricing",
						"--spring.cloud.stream.bindings.uppercase-out-0.destination=priced-orders",
						"--spring.cloud.stream.bindings.uppercase-out-0.content-type=text/plain",
						"--spring.cloud.stream.bindings.log-in-0.destination=priced-orders",
						"--spring.cloud.stream.output-bindings=audit")) {

			BindingsLifecycleController controller = context.getBean(BindingsLifecycleController.class);
			List<BindingTopology> topology = controller.queryTopology();

			assertThat(topology).extracting(BindingTopology::bindingName)
					.containsExactlyInAnyOrder("uppercase-in-0", "log-in-0", "uppercase-out-0", "audit");
			assertThat(find(topology, "uppercase-in-0")).usingRecursiveComparison()
					.ignoringFields("binderName", "binderType")
					.isEqualTo(new BindingTopology("uppercase-in-0", BindingTopology.INPUT, "orders", "pricing",
							null, null, "application/json", "uppercase"));
			assertThat(find(topology, "uppercase-out-0")).usingRecursiveComparison()
					.ignoringFields("binderName", "binderType")
					.isEqualTo(new BindingTopology("uppercase-out-0", BindingTopology.OUTPUT, "priced-orders", null,
							null, null, "text/plain", "uppercase"));
			assertThat(find(topology, "log-in-0").direction()).isEqualTo(BindingTopology.INPUT);
			assertThat(find(topology, "log-in-0").destination()).isEqualTo("priced-orders");
			assertThat(find(topology, "log-in-0").functionDefinition()).isEqualTo("log");
			assertThat(find(topology, "audit").direction()).isEqualTo(BindingTopology.OUTPUT);
			assertThat(find(topology, "audit").functionDefinition()).isNull();
			for (BindingTopology binding : topology) {
				Binding<?> bound = controller.queryState(binding.bindingName()).get(0);
				assertThat(binding.binderName()).isEqualTo(bound.getBinderName());
				assertThat(binding.binderType()).isEqualTo(bound.getBinderType());
			}
		}
	}

	private static BindingTopology find(List<BindingTopology> topology, String bindingName) {
		return topology.stream()
				.filter(binding -> binding.bindingName().equals(bindingName))
				.findFirst()
				.orElseThrow();
	}

	@EnableAutoConfiguration
	static class Functions {

		@Bean
		Function<String, String> uppercase() {
			return String::toUpperCase;
		}

		@Bean
		Consumer<String> log() {
			return message -> {
			};
		}

	}

}
