"""initContainer da api e do worker: espera o tópico de lotes existir no Kafka.

No Compose isso é o depends_on (kafka-init concluído). No Kubernetes não há
ordem de subida, e com auto-create desligado o produtor e o consumidor
falhariam (ou demorariam minutos para ver o tópico) se subissem antes do
Job kafka-init. Usa o aiokafka que já está na imagem do serviço.
"""

import asyncio
import os
import sys

from aiokafka.admin import AIOKafkaAdminClient

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ["KAFKA_TOPIC_LOTES"]
TIMEOUT_SECONDS = int(os.getenv("WAIT_TIMEOUT_SECONDS", "300"))


async def main() -> int:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + TIMEOUT_SECONDS
    while loop.time() < deadline:
        client = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP, request_timeout_ms=5000)
        try:
            await client.start()
            topics = await client.list_topics()
            if TOPIC in topics:
                print(f"tópico {TOPIC} disponível em {BOOTSTRAP}", flush=True)
                return 0
            print(f"aguardando o tópico {TOPIC} (kafka-init)...", flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"aguardando o Kafka em {BOOTSTRAP}: {exc}", flush=True)
        finally:
            try:
                await client.close()
            except Exception:  # noqa: BLE001
                pass
        await asyncio.sleep(3)
    print(f"tempo esgotado esperando {TOPIC}", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
