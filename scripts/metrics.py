"""Export aggregate outcomes and group lag without joining a consumer group."""

import os
from http.server import BaseHTTPRequestHandler, HTTPServer

from confluent_kafka import Consumer, TopicPartition

from taxiflow.adapters.bootstrap import connect

client = Consumer(
    {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "taxiflow-windows-v1",
        "enable.auto.commit": False,
    }
)


def collect():
    with connect() as db:
        counts = db.execute(
            """SELECT coalesce(sum(trip_count), 0),
                      (SELECT late FROM report_outcomes),
                      (SELECT invalid FROM report_outcomes)
               FROM window_aggregates"""
        ).fetchone()
    lines = ["# TYPE taxiflow_records_total counter"]
    for label, value in zip(["accepted", "late", "invalid"], counts, strict=True):
        lines.append(f'taxiflow_records_total{{outcome="{label}"}} {value}')
    lines.append("# TYPE taxiflow_lag gauge")
    for tp in client.committed([TopicPartition("trips", i) for i in range(3)], timeout=5):
        low, high = client.get_watermark_offsets(tp, timeout=3)
        lag = max(0, high - max(low, tp.offset))
        lines.append(f'taxiflow_lag{{partition="{tp.partition}"}} {lag}')
    return ("\n".join(lines) + "\n").encode()


class Metrics(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            data = collect()
        except Exception as exc:
            self.log_error("Collection failed: %s", exc)
            self.send_error(503)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9108), Metrics).serve_forever()
