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

/**
 * Describes one binding of the application, so that tools and AI agents can read the event topology
 * without parsing the configuration. See {@link BindingsLifecycleController#queryTopology()}.
 *
 * @param bindingName the binding name, for example {@code uppercase-in-0}
 * @param direction {@code input} or {@code output}
 * @param destination the destination of the binding, for example a Kafka topic or a RabbitMQ exchange
 * @param group the consumer group, or {@code null} for an output binding or an anonymous consumer
 * @param binderName the name of the binder that created the binding
 * @param binderType the type of that binder, for example {@code kafka} or {@code rabbit}
 * @param contentType the content type of the binding
 * @param functionDefinition the definition of the function the binding belongs to, or {@code null} for a binding
 * that does not belong to a function, for example an output binding declared with
 * {@code spring.cloud.stream.output-bindings}, and for bindings of binders that bind functions themselves, such as
 * the Kafka Streams binder
 * @author Oleksii Fenin
 * @since 5.1.1
 */
public record BindingTopology(String bindingName, String direction, String destination, String group,
		String binderName, String binderType, String contentType, String functionDefinition) {

	/**
	 * The {@link #direction()} of an input binding.
	 */
	public static final String INPUT = "input";

	/**
	 * The {@link #direction()} of an output binding.
	 */
	public static final String OUTPUT = "output";

}
