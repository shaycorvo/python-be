import asyncio
import json
import time
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.responses import StreamingResponse

app = FastAPI(title="StreamPy API")

@app.get("/health_check")
async def health_check() -> dict[str, str]:
	return {"status": "success", "message": "service is healthy"}

async def _stream_words(message: str, delay: int) -> AsyncIterator[bytes]:
	words = message.split()
	for i, word in enumerate(words):
		payload = json.dumps({"chunk": f"{word} "})
		event = f"event: delta\ndata: {payload}\n\n"
		yield event.encode("utf-8")
		
		# Use 5-second delay for the last word only, normal delay for others
		if i == len(words) - 2:
			await asyncio.sleep(20)
		else:
			await asyncio.sleep(delay)

async def _stream_words_with_heartbeat(message: str, content_delay: int) -> AsyncIterator[bytes]:
	words = message.split()
	word_index = 0
	last_word_time = time.time()
	heartbeat_interval = 0.1  # Send heartbeat every 0.1 seconds
	
	while word_index < len(words):
		current_time = time.time()
		
		# Check if it's time to send the next word
		if current_time - last_word_time >= content_delay:
			word = words[word_index]
			payload = json.dumps({"chunk": f"{word} ", "type": "content"})
			event = f"event: delta\ndata: {payload}\n\n"
			yield event.encode("utf-8")
			
			word_index += 1
			last_word_time = current_time
			
			# Use 5-second delay for the last 2 words
			if word_index >= len(words) - 2:
				content_delay = 5
		else:
			# Send heartbeat
			heartbeat_payload = json.dumps({
				"type": "heartbeat", 
				"timestamp": current_time,
				"words_remaining": len(words) - word_index
			})
			heartbeat_event = f"event: heartbeat\ndata: {heartbeat_payload}\n\n"
			yield heartbeat_event.encode("utf-8")
		
		await asyncio.sleep(heartbeat_interval)

@app.get("/test_stream")
async def test_stream() -> StreamingResponse:
	message = "thequickbrownfoxjumpsoverthelazydog1 thequickbrownfoxjumpsoverthelazydog2 thequickbrownfoxjumpsoverthelazydog3 thequickbrownfoxjumpsoverthelazydog4 thequickbrownfoxjumpsoverthelazydog5 thequickbrownfoxjumpsoverthelazydog6 thequickbrownfoxjumpsoverthelazydog7 thequickbrownfoxjumpsoverthelazydog8"
	return StreamingResponse(
		_stream_words(message, delay=0.1),
		media_type="text/event-stream",
		headers={"Cache-Control": "no-cache"},
	)

@app.get("/test_stream_heartbeat")
async def test_stream_heartbeat() -> StreamingResponse:
	message = "thequickbrownfoxjumpsoverthelazydog1 thequickbrownfoxjumpsoverthelazydog2 thequickbrownfoxjumpsoverthelazydog3 thequickbrownfoxjumpsoverthelazydog4 thequickbrownfoxjumpsoverthelazydog5 thequickbrownfoxjumpsoverthelazydog6 thequickbrownfoxjumpsoverthelazydog7 thequickbrownfoxjumpsoverthelazydog8"
	return StreamingResponse(
		_stream_words_with_heartbeat(message, content_delay=1.0),
		media_type="text/event-stream",
		headers={
			"Cache-Control": "no-cache",
			"Connection": "keep-alive",
			"X-Accel-Buffering": "no"  # Disable nginx buffering
		},
	)

if __name__ == "__main__":
	import uvicorn
	uvicorn.run(app, host="0.0.0.0", port=8000)
