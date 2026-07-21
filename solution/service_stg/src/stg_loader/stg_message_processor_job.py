import json
from logging import Logger
from typing import List, Dict, Optional
from datetime import datetime
from lib.kafka_connect import KafkaConsumer, KafkaProducer
from lib.redis import RedisClient
from stg_loader.repository.stg_repository import StgRepository

class StgMessageProcessor:
    def __init__(self, consumer: KafkaConsumer, producer: KafkaProducer, redis_client: RedisClient, 
                 stg_repository: StgRepository, batch_size: int, logger: Logger) -> None:
        self._consumer = consumer
        self._producer = producer
        self._redis = redis_client
        self._stg_repository = stg_repository
        self._batch_size = batch_size
        self._logger = logger

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: STG START")
        processed_count = 0

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if not msg: break
            processed_count += 1

            try:
                order = msg['payload']
                # Вставка в STG таблицу
                self._stg_repository.order_events_insert(msg["object_id"], msg["object_type"], msg["sent_dttm"], json.dumps(order))

                # Обогащение из Redis
                user = self._redis.get(order["user"]["id"])
                restaurant = self._redis.get(order['restaurant']['id'])
                
                dst_msg = {
                    "object_id": msg["object_id"],
                    "object_type": "order",
                    "payload": {
                        "id": msg["object_id"],
                        "date": order["date"],
                        "cost": order["cost"],
                        "payment": order["payment"],
                        "status": order["final_status"],
                        "restaurant": {"id": restaurant["id"], "name": restaurant["name"]},
                        "user": {"id": user["id"], "name": user["name"], "login": user["login"]},
                        "products": self._format_items(order["order_items"], restaurant)
                    }
                }
                self._producer.produce(dst_msg)
            except Exception as e:
                self._logger.error(f"STG Error: {e}")
                return

        if processed_count > 0:
            self._consumer.commit()
        self._logger.info(f"{datetime.utcnow()}: STG FINISH")

    def _format_items(self, order_items, restaurant) -> List[Dict]:
        items = []
        menu = restaurant["menu"]
        for it in order_items:
            menu_item = next(x for x in menu if x["_id"] == it["id"])
            items.append({
                "id": it["id"], "price": it["price"], "quantity": it["quantity"],
                "name": menu_item["name"], "category": menu_item["category"]
            })
        return items