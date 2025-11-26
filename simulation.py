from raft.admin_commands import CommandController
from raft.client import Client
from raft.common_models import ServerID
from raft.network import Network
from raft.server import Server

from typing import Dict

from multiprocessing import Queue


class Simulation:
    servers: Dict[ServerID, Server]
    network: Network
    client: Client

    command_controller: CommandController

    incoming_chan: Queue
    outgoing_chan: Queue

    def __init__(self, incoming_chan: Queue, outgoing_chan: Queue):
        self.incoming_chan = incoming_chan
        self.outgoing_chan = outgoing_chan

        network = Network(nodes=[0, 1, 2, 3, 4])
        server0 = Server(my_id=0, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
        server1 = Server(my_id=1, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
        server2 = Server(my_id=2, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
        server3 = Server(my_id=3, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)
        server4 = Server(my_id=4, nodes_in_cluster=[0, 1, 2, 3, 4], network=network)

        servers = {0: server0, 1: server1, 2: server2, 3: server3, 4: server4}
        client = Client(100, servers=servers, network=network)
        command_controller = CommandController(
            servers=servers, network=network, client=client
        )

        self.servers = servers
        self.network = network
        self.client = client
        self.command_controller = command_controller

    def start_simulation(self):
        pass
