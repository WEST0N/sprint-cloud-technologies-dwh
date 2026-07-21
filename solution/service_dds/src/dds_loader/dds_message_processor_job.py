from datetime import datetime
from logging import Logger
import json

from lib.kafka_connect import KafkaConsumer, KafkaProducer
from dds_loader.repository.dds_repository import DdsRepository

class DdsMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 producer: KafkaProducer,
                 repository: DdsRepository,
                 logger: Logger) -> None:
        self._consumer = consumer
        self._producer = producer
        self._repository = repository
        self._logger = logger
        self._batch_size = 30

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: DDS Job Start")
        
        processed_count = 0 

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if not msg:
                break

            payload = msg['payload']
            
            # 1. Вставка в базу
            self._logger.info(f"Attempting to insert order {payload.get('id')} to DB...")
            self._repository.insert_order(payload)
            self._logger.info(f"Order {payload.get('id')} inserted successfully!")
            
            # 2. Отправка в Kafka
            dst_msg = {
                "object_id": msg["object_id"],
                "object_type": "order_dds",
                "payload": payload
            }
            self._producer.produce(dst_msg)
            
            processed_count += 1

        if processed_count > 0:
            self._consumer.commit()
            self._logger.info(f"DDS Job: Committed {processed_count} messages")

        self._logger.info(f"{datetime.utcnow()}: DDS Job Finish")