import asyncio


async def copy_stream(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def forward(reader, writer):
    upstream_writer = None
    try:
        upstream_reader, upstream_writer = await asyncio.open_connection(
            "jupyter", 4040
        )
        await asyncio.gather(
            copy_stream(reader, upstream_writer),
            copy_stream(upstream_reader, writer),
        )
    except OSError as error:
        print(error, flush=True)
    finally:
        writer.close()
        if upstream_writer is not None:
            upstream_writer.close()


async def main():
    server = await asyncio.start_server(forward, "0.0.0.0", 8080)
    print("Spark UI forwarder ready on Windows port 14040", flush=True)
    async with server:
        await server.serve_forever()


asyncio.run(main())