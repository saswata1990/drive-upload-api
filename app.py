from fastapi import FastAPI, UploadFile, File
from fastapi.middleware.cors import CORSMiddleware
import hashlib
import os
from queue import Queue
from threading import Thread
import redis
import json
import base64

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ================= CONFIG =================
CHUNK_SIZE = 1024 * 1024  # 1 MB
UPLOAD_DIR = "uploads"

os.makedirs(UPLOAD_DIR, exist_ok=True)

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
QUEUE_NAME = "file_chunks"

# ================= QUEUE =================
# chunk_queue = Queue()

# ================= WORKER =================
# def worker():
#     while True:
#         task = chunk_queue.get()
#         if task is None:
#             break

#         print(f"[WORKER] Processing chunk: {task}")
#         # TODO: Add processing (OCR / embeddings / scan)

#         chunk_queue.task_done()

# # Start background worker
# Thread(target=worker, daemon=True).start()

# ================= CHUNK FUNCTION =================
def chunk_and_hash(file_path: str, filename: str):
    chunks_meta = []

    with open(file_path, "rb") as f:
        index = 0

        while True:
            data = f.read(CHUNK_SIZE)
            if not data:
                break

            # Compute SHA-256 hash
            hash_val = hashlib.sha256(data).hexdigest()

            chunk_info = {
                "fileId": filename+f"_chunk_{index}",
                "chunk_index": index,
                "hash": hash_val,
                "data": base64.b64encode(data).decode('utf-8'),  # Encode binary data to base64 string
                "size": len(data)
            }

            # Push to queue
            r.rpush(QUEUE_NAME, json.dumps(chunk_info))
            # chunk_queue.put(chunk_info)

            chunks_meta.append(chunk_info)
            index += 1

    return chunks_meta

# ================= API =================
@app.post("/upload-chunk")
async def upload_and_chunk(file: UploadFile = File(...)):
    file_path = os.path.join(UPLOAD_DIR, file.filename)

    # Save file
    with open(file_path, "wb") as f:
        content = await file.read()
        f.write(content)

    # Chunk + hash + queue
    chunks = chunk_and_hash(file_path,file.filename)

    return {
        "msg": f"File uploaded : {file.filename}",
        # "total_chunks": len(chunks),
        # "chunks": chunks
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="localhost", port=8000)