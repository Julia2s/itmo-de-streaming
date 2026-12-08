"""Record Kafka group lag and the number of durable Iceberg answers."""
import argparse
import json
import time
from confluent_kafka import TopicPartition
from common import REPORT, RUN_ID, answers, consumer, log


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--samples', type=int, default=1)
    parser.add_argument('--interval', type=float, default=5.)
    args = parser.parse_args()
    client = consumer('decision')
    try:
        for i in range(args.samples):
            committed = client.committed([TopicPartition('vacancies',0)], timeout=10)[0].offset
            low, high = client.get_watermark_offsets(TopicPartition('vacancies',0), timeout=10, cached=False)
            durable = len(answers())
            producer_log = REPORT/'producer.jsonl'
            sent = sum(json.loads(line)['event']=='sent' for line in producer_log.read_text(encoding='utf-8').splitlines()) if producer_log.exists() else 0
            log('metrics', 'sample', committed_offset=max(committed, low), high_offset=high,
                kafka_group_lag=high-max(committed,low), sent=sent, iceberg_rows=durable,
                end_to_end_pending=sent-durable)
            if i+1 < args.samples:
                time.sleep(args.interval)
    finally:
        client.close()


if __name__ == '__main__':
    main()
