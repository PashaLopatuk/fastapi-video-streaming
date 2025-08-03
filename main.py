import asyncio
from contextlib import asynccontextmanager
import os
from typing import Annotated, AsyncGenerator, Generator
import aiofiles

import cv2

from fastapi import FastAPI, Header
from fastapi.responses import HTMLResponse, StreamingResponse
import threading
    

class Camera:
    def __init__(self, url: str | int = 0):
        self.cap = cv2.VideoCapture(url)
        self.lock = threading.Lock()
        
    def get_frame(self):
        with self.lock:
            ret, frame = self.cap.read()
            if not ret:
                return b''
            
            ret, jpeg = cv2.imencode('.jpg', frame)
            if not ret:
                return b''
                
            return jpeg.tobytes()
    
    def release(self):
        with self.lock:
            if self.cap.isOpened():
                self.cap.release()


camera = Camera()


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        yield
    except asyncio.exceptions.CancelledError as error:
        print(error.args)
    finally:
        camera.release()
        print("Camera resource released.")


app = FastAPI(lifespan=lifespan)


FILE_PATH = "./IMG_8236.mp4"

async def video_stream():
    async with aiofiles.open(FILE_PATH, mode="rb") as videofile:
        while chunk := await videofile.read(1024 * 1024):
            if not chunk:
                break
            yield (
                b'--frame\r\n'
                b'Content-Type: video/mp4\r\n\r\n' + chunk + b'\r\n'
            )



def read_frames() -> Generator[bytes, None]:
    try:
        while True:
            frame = camera.get_frame()
            
            if frame:
                yield (
                    b'--frame\r\n'
                    b'Content-Type: image/jpeg\r\n\r\n' + frame + b'\r\n'
                )
                
            else:
                break

    except (asyncio.CancelledError, GeneratorExit):
        print("Frame generation cancelled.")
    finally:
        print("Frame generator exited.")


@app.get("/camera")
async def get_camera_stream():
    return StreamingResponse(
        read_frames(),
        media_type='multipart/x-mixed-replace; boundary=frame'
    )

async def cursored_file_stream(start_pos: int, chunk_size: int):
    async with aiofiles.open(FILE_PATH, mode="rb") as f:
        await f.seek(start_pos)
        remaining = chunk_size
        while remaining > 0:
            chunk = await f.read(min(1024 * 1024, remaining))
            if not chunk:
                break
            yield chunk
            remaining -= len(chunk)


FILE_SIZE = os.path.getsize(FILE_PATH)
FILE_START = 0
FILE_END = FILE_SIZE - 1


@app.get(
    "/video",
    response_class=StreamingResponse,
)
async def get_video_stream(
    range: Annotated[str, Header()]
) -> StreamingResponse:
    
    bytes_range = range.replace("bytes=", "").split("-")
    start = int(bytes_range[0])
    end = FILE_END
    
    if bytes_range[1]:
        end = int(bytes_range[1])
    
    chunk_size = (end - start) + 1
    
    return StreamingResponse(
        cursored_file_stream(start, chunk_size), 
        media_type="multipart/x-mixed-replace; boundary=frame",
        status_code=206,
        headers={
            "Content-Range": f"bytes {start}-{end}/{FILE_SIZE}",
            "Accept-Ranges": "bytes",
            "Content-Length": str(chunk_size),
            "Content-Type": "video/mp4",
        }
    )

async def read_home_page():
    async with aiofiles.open("./home.html", mode='rb') as htmlfile:
        return await htmlfile.read()


@app.get("/")
async def get_home():
    
    return HTMLResponse(await read_home_page())
