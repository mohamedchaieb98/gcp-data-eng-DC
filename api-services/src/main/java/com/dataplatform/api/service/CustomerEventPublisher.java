package com.dataplatform.api.service;

import com.dataplatform.api.model.CustomerDocument;

/** Publishes transactional customer lifecycle events to the asynchronous streaming path. */
public interface CustomerEventPublisher {

  void publishAccountCreated(CustomerDocument customer);
}
