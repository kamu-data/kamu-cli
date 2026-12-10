/*
 * Resource controllers consume lifecycle messages themselves, one consumer
 * each, so the consumer that relayed the messages to them is gone.
 */

DELETE FROM outbox_message_consumptions
    WHERE consumer_name = 'dev.kamu.domain.resources.ResourceLifecycleEventBridge';
