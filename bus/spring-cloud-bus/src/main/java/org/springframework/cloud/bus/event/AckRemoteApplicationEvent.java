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

package org.springframework.cloud.bus.event;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * An event that signals an ack of a specific {@link RemoteApplicationEvent}. These events
 * can be monitored by any applications that want to audit the responses to bus events.
 * They behave like normal remote application events, in the sense that if the destination
 * service matches the local service ID the application fires the event in its context.
 *
 * @author Dave Syer
 *
 */
@SuppressWarnings("serial")
public class AckRemoteApplicationEvent extends RemoteApplicationEvent {

	private final String ackId;

	private final String ackDestinationService;

	private Class<? extends RemoteApplicationEvent> event;

	@SuppressWarnings("unused")
	@JsonCreator
	private AckRemoteApplicationEvent() {
		super();
		this.ackDestinationService = null;
		this.ackId = null;
		this.event = null;
	}

	public AckRemoteApplicationEvent(Object source, String originService, Destination destination,
			String ackDestinationService, String ackId, Class<? extends RemoteApplicationEvent> type) {
		super(source, originService, destination);
		this.ackDestinationService = ackDestinationService;
		this.ackId = ackId;
		this.event = type;
	}

	public String getAckId() {
		return this.ackId;
	}

	public String getAckDestinationService() {
		return this.ackDestinationService;
	}

	public Class<? extends RemoteApplicationEvent> getEvent() {
		return this.event;
	}

	/**
	 * Used by Jackson to set the remote class name of the event implementation. If the
	 * implementing class is unknown to this app, or is not a
	 * {@link RemoteApplicationEvent}, set the event to
	 * {@link UnknownRemoteApplicationEvent}. The class is loaded without being
	 * initialized, since its name comes from the bus message.
	 * @param eventName the fq class name of the event implementation, not null
	 */
	@JsonProperty("event")
	@SuppressWarnings("unchecked")
	public void setEventName(String eventName) {
		try {
			Class<?> type = Class.forName(eventName, false, AckRemoteApplicationEvent.class.getClassLoader());
			this.event = RemoteApplicationEvent.class.isAssignableFrom(type)
					? (Class<? extends RemoteApplicationEvent>) type : UnknownRemoteApplicationEvent.class;
		}
		catch (ClassNotFoundException | LinkageError e) {
			// LinkageError: the class exists, but it or a type it needs cannot be loaded
			this.event = UnknownRemoteApplicationEvent.class;
		}
	}

	@Override
	public int hashCode() {
		final int prime = 31;
		int result = super.hashCode();
		result = prime * result + ((this.ackDestinationService == null) ? 0 : this.ackDestinationService.hashCode());
		result = prime * result + ((this.ackId == null) ? 0 : this.ackId.hashCode());
		result = prime * result + ((this.event == null) ? 0 : this.event.hashCode());
		return result;
	}

	@Override
	public boolean equals(Object obj) {
		if (this == obj) {
			return true;
		}
		if (!super.equals(obj)) {
			return false;
		}
		if (getClass() != obj.getClass()) {
			return false;
		}
		AckRemoteApplicationEvent other = (AckRemoteApplicationEvent) obj;
		if (this.ackDestinationService == null) {
			if (other.ackDestinationService != null) {
				return false;
			}
		}
		else if (!this.ackDestinationService.equals(other.ackDestinationService)) {
			return false;
		}
		if (this.ackId == null) {
			if (other.ackId != null) {
				return false;
			}
		}
		else if (!this.ackId.equals(other.ackId)) {
			return false;
		}
		if (this.event == null) {
			if (other.event != null) {
				return false;
			}
		}
		else if (!this.event.equals(other.event)) {
			return false;
		}
		return true;
	}

}
