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

package org.springframework.cloud.stream.endpoint;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.boot.actuate.endpoint.SanitizingFunction;
import org.springframework.cloud.stream.binding.BindingTopology;
import org.springframework.cloud.stream.binding.BindingsLifecycleController;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link BindingsTopologyEndpoint} (GH-3380).
 *
 * @author Oleksii Fenin
 */
class BindingsTopologyEndpointTests {

	private final BindingsLifecycleController controller = mock(BindingsLifecycleController.class);

	BindingsTopologyEndpointTests() {
		given(this.controller.getObjectMapper()).willReturn(JsonMapper.builder().build());
		given(this.controller.queryTopology()).willReturn(List.of(new BindingTopology("uppercase-in-0",
				BindingTopology.INPUT, "orders", "pricing", "kafka", "kafka", "application/json", "uppercase")));
	}

	@Test
	void returnsTopologyAsMaps() {
		List<Map<String, Object>> topology = new BindingsTopologyEndpoint(this.controller, null).topology();

		assertThat(topology).containsExactly(Map.of("bindingName", "uppercase-in-0", "direction", "input",
				"destination", "orders", "group", "pricing", "binderName", "kafka", "binderType", "kafka",
				"contentType", "application/json", "functionDefinition", "uppercase"));
	}

	@Test
	void appliesSanitizingFunctions() {
		SanitizingFunction maskDestinations =
				data -> "destination".equals(data.getKey()) ? data.withValue("******") : data;

		List<Map<String, Object>> topology =
				new BindingsTopologyEndpoint(this.controller, List.of(maskDestinations)).topology();

		assertThat(topology.get(0)).containsEntry("destination", "******").containsEntry("group", "pricing");
	}

}
