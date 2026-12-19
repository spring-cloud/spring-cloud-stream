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

import java.util.Map;

/**
 * Implemented by an application exception to contribute headers when a binder
 * publishes the failed record to a dead-letter queue.
 */
public interface DlqHeadersProvider {

	/**
	 * Return application headers to add to the dead-letter record.
	 * @return header names and text values, or an empty map to contribute no headers
	 */
	Map<String, String> getDlqHeaders();

}
