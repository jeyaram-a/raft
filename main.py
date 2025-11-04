from raft.server import Server
from raft.network import Network

import asyncio

async def main():
    network = Network(nodes=[1,2,3,4,5])
    server1 = Server(
        my_id=1,
        nodes_in_cluster=[1,2,3,4,5],
        network=network
    )
    server2 = Server(
        my_id=2,
        nodes_in_cluster=[1,2,3,4,5],
        network=network
    )
    server3 = Server(
        my_id=3,
        nodes_in_cluster=[1,2,3,4,5],
        network=network
    )
    server4 = Server(
        my_id=4,
        nodes_in_cluster=[1,2,3,4,5],
        network=network
    )
    server5 = Server(
        my_id=5,
        nodes_in_cluster=[1,2,3,4,5],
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
