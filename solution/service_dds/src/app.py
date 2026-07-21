import logging
import os
from flask import Flask
from apscheduler.schedulers.background import BackgroundScheduler

from app_config import AppConfig
from dds_loader.dds_message_processor_job import DdsMessageProcessor
from dds_loader.repository.dds_repository import DdsRepository

app = Flask(__name__)
config = AppConfig()

@app.get('/health')
def health():
    return 'healthy'

if __name__ == '__main__':
    app.logger.setLevel(logging.DEBUG)

    # Отладочная печать для проверки конфига при старте
    print("Checking Kafka Config...")
    print(f"BOOTSTRAP_SERVERS: {os.getenv('KAFKA_HOST')}:{os.getenv('KAFKA_PORT')}")
    print(f"TOPIC_IN: {os.getenv('KAFKA_SOURCE_TOPIC')}")
    print(f"TOPIC_OUT: {os.getenv('KAFKA_DESTINATION_TOPIC')}")

    # Инициализация компонентов
    consumer = config.kafka_consumer()
    producer = config.kafka_producer()
    pg_db = config.pg_warehouse_db()
    repo = DdsRepository(pg_db)

    proc = DdsMessageProcessor(
        consumer=consumer,
        producer=producer,
        repository=repo,
        logger=app.logger
    )

    scheduler = BackgroundScheduler()
    # Запускаем раз в 25 секунд
    scheduler.add_job(func=proc.run, trigger="interval", seconds=25)
    scheduler.start()

    app.run(debug=True, host='0.0.0.0', use_reloader=False)