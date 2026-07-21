from datetime import datetime
from logging import Logger
from lib.kafka_connect import KafkaConsumer
from cdm_loader.repository.cdm_repository import CdmRepository

class CdmMessageProcessor:
    def __init__(self, consumer: KafkaConsumer, repository: CdmRepository, logger: Logger) -> None:
        self._consumer = consumer
        self._repository = repository
        self._logger = logger
        self._batch_size = 30

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: CDM Job Start")

        processed_count = 0
        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if not msg:
                break

            payload = msg['payload']
            
            # Логируем процесс
            self._logger.info(f"CDM processing order for user {payload['user']['id']}")
            
            # Пишем в базу
            self._repository.update_user_counters(payload)
            processed_count += 1

        if processed_count > 0:
            self._consumer.commit()
            self._logger.info(f"CDM Job: Processed and committed {processed_count} messages")

        self._logger.info(f"{datetime.utcnow()}: CDM Job Finish")