class AdminCommand:
    entity: str
    operation: str
    a: str
    b: str

    # kill s $server_id $delay
    # kill n $server_id $server_id $delay
    def __init__(self, command_str: str) -> None:
        parts = command_str.split(" ")
        assert len(parts) == 3 or len(parts) == 4, "Invalid admin command"
        self.entity = parts[0]
        self.operation = parts[1]
        self.a = parts[2]
        if len(parts) == 4:
            self.b = parts[3]
