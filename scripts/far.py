"""A TCP proxy to 127.0.0.1:<port> that holds everything <ms> each way, for it-private-mysql.sh: distance, not bandwidth.
Prints its own port."""
import asyncio
import sys

PORT, DELAY = int(sys.argv[1]), int(sys.argv[2]) / 1000


async def pipe(reader, writer):
	loop, queue = asyncio.get_running_loop(), asyncio.Queue()

	async def out():
		while True:
			at, data = await queue.get()
			await asyncio.sleep(max(0, at - loop.time()))
			if not data:
				writer.close()
				return
			writer.write(data)
			await writer.drain()

	sending = asyncio.create_task(out())
	while True:
		try:
			data = await reader.read(1 << 18)
		except OSError:
			data = b""
		queue.put_nowait((loop.time() + DELAY, data))
		if not data:
			return await sending


async def one(reader, writer):
	to_reader, to_writer = await asyncio.open_connection("127.0.0.1", PORT, limit=1 << 20)
	await asyncio.gather(pipe(reader, to_writer), pipe(to_reader, writer), return_exceptions=True)


async def main():
	server = await asyncio.start_server(one, "127.0.0.1", 0, limit=1 << 20)
	print(server.sockets[0].getsockname()[1], flush=True)
	await server.serve_forever()


asyncio.run(main())
