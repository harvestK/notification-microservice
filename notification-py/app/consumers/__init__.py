"""
Consumers layer — RabbitMQ message consumers.
Handles transport concerns: ACK/NACK, retry routing, DLQ escalation.
Delegates all business logic to the service layer.
"""
