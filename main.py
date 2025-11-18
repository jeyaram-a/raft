import asyncio

from loguru import logger

from raft.admin_commands import AdminCommandController
from raft.client import Client
from raft.network import Network
from raft.server import Server


async def main():
    logger.remove()
    logger.add("logs/log.log", rotation="10 MB", compression="zip", level="DEBUG")

    network = Network(nodes=[0, 1, 2, 3, 4])
    server0 = Server(my_id=0, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
    server1 = Server(my_id=1, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
    server2 = Server(my_id=2, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
    server3 = Server(my_id=3, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
    server4 = Server(my_id=4, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)

    servers = {0: server0, 1: server1, 2: server2, 3: server3, 4: server4}
    client = Client(100, servers=servers, network=network)

    await server0.start()
    await server1.start()
    await server2.start()
    await server3.start()
    await server4.start()

    admin_command_controller = AdminCommandController(
        servers=servers, network=network, client=client
    )

    input_task = asyncio.create_task(admin_command_controller.wait_for_command())

    await input_task
    while True:
        await asyncio.sleep(0)


if __name__ == "__main__":
    asyncio.run(main())
