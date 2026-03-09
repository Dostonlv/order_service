package kafka

const (
	TopicOrdersEvents = "orders.events"
	TopicInventoryEvents = "inventory.events"
	TopicPaymentsEvents = "payments.events"
)

const (
	EventTypeOrderPlaced    = "order.placed"
	EventTypeOrderCancelled = "order.cancelled"
)
