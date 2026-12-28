import os
import redis
from dotenv import load_dotenv

load_dotenv()

def get_redis_client():
    client = redis.Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6380/0"),
        decode_responses=True
    )
    client.ping()
    return client

if __name__ == "__main__":
    client = get_redis_client()
    print("Connexion Redis réussie :", client.ping())
