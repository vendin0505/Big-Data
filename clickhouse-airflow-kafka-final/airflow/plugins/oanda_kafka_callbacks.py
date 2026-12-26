import logging

def check_kafka_message(message):
    """Возвращает True/значение, когда пришло сообщение в топик."""
    val = message.value()
    if val:
        logging.info(f"Получен сигнал из Kafka: partition={message.partition()}, offset={message.offset()}")
        return True
    return False


def process_consumed_batch(message):
    """Вызывается ConsumeFromTopicOperator для каждого сообщения в микро-батче."""
    val = message.value()
    raw_val = val.decode("utf-8", errors="replace") if val else "EMPTY"
    logging.info(f"[Consumed] offset={message.offset()} | payload_preview={raw_val[:120]}")
