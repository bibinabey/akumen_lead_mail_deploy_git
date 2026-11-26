import json
from azure.storage.queue import QueueClient

conn = "UseDevelopmentStorage=true"
queue_name = "contact-form-webhook-queue"

message_id = "AAMkADdlOWNhMjc3LTVjMWEtNDNlYS04MzVlLWE5Yjk3YzIxZDcyMwBGAAAAAACFxAZs3RDJQY4ZvNJ7wER-BwAT0sKtkG9JSquhj9c1xx2hAAAAAAEMAAAT0sKtkG9JSquhj9c1xx2hAAD-vrO5AAA="

queue = QueueClient.from_connection_string(conn, queue_name)

# Do not call queue.create_queue() if the queue already exists.
queue.send_message(json.dumps({"message_id": message_id}))

print("Queued:", message_id)