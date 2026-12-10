from faststream.rabbit import Channel, ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import settings

VISITS_EXCHANGE = RabbitExchange("visits", type=ExchangeType.TOPIC, durable=True)
VISIT_COMPLETED_ROUTING_KEY = "visit.completed"
BILLING_VISIT_COMPLETED_QUEUE = RabbitQueue(
    "billing.visit_completed", durable=True, routing_key=VISIT_COMPLETED_ROUTING_KEY
)


def create_broker() -> RabbitBroker:
    # A mandatory message with no bound queue must fail the publish, not vanish silently.
    return RabbitBroker(settings.rabbit_url, default_channel=Channel(on_return_raises=True))
