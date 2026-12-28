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

import org.springframework.boot.actuate.endpoint.SanitizableData;
import org.springframework.boot.actuate.endpoint.Sanitizer;
import org.springframework.boot.actuate.endpoint.SanitizingFunction;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.cloud.stream.binding.BindingTopology;
import org.springframework.cloud.stream.binding.BindingsLifecycleController;
import org.springframework.lang.Nullable;
import org.springframework.util.CollectionUtils;

/**
 * Actuator endpoint that describes the event topology of the application in a machine-readable form:
 * one entry per binding, see {@link BindingTopology}.
 *
 * @author Oleksii Fenin
 * @since 5.1.1
 */
@Endpoint(id = "bindingstopology")
public class BindingsTopologyEndpoint {

	private final BindingsLifecycleController lifecycleController;

	private final Sanitizer sanitizer;

	/**
	 * @param lifecycleController {@link BindingsLifecycleController}
	 * @param sanitizingFunctions user provided {@link SanitizingFunction} beans, applied to every value as in
	 * {@link BindingsEndpoint}
	 */
	public BindingsTopologyEndpoint(BindingsLifecycleController lifecycleController,
			@Nullable List<SanitizingFunction> sanitizingFunctions) {
		this.lifecycleController = lifecycleController;
		this.sanitizer = CollectionUtils.isEmpty(sanitizingFunctions) ? null : new Sanitizer(sanitizingFunctions);
	}

	@ReadOperation
	@SuppressWarnings("unchecked")
	public List<Map<String, Object>> topology() {
		List<Map<String, Object>> topology = this.lifecycleController.getObjectMapper()
			.convertValue(this.lifecycleController.queryTopology(), List.class);
		if (this.sanitizer != null) {
			for (Map<String, Object> binding : topology) {
				binding.replaceAll((key, value) -> this.sanitizer.sanitize(new SanitizableData(null, key, value), true));
			}
		}
		return topology;
	}

}
