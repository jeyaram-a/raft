from raft.server import Server
from raft.network import Network
from loguru import logger
import asyncio

async def main():

    logger.remove()
    logger.add("logs/log.log", rotation="10 MB", compression="zip", level="DEBUG")

    network = Network(nodes=[0,1,2,3,4])
    server1 = Server(
        my_id=0,
        nodes_in_cluster=[0,1,2,3,4],
        network=network
    )
    server2 = Server(
        my_id=1,
        nodes_in_cluster=[0,1,2,3,4],
        network=network
    )
    server3 = Server(
        my_id=2,
        nodes_in_cluster=[0,1,2,3,4],
        network=network
    )
    server4 = Server(
        my_id=3,
        nodes_in_cluster=[0,1,2,3,4],
        network=network
    )
    server5 = Server(
        my_id=4,
        nodes_in_cluster=[0,1,2,3,4],
        network=network
    )

    await server1.start()
    await server2.start()
    await server3.start()
    await server4.start()
    await server5.start()

    

    while True:
        await asyncio.sleep(0)


if __name__ == "__main__":
    asyncio.run(main())
