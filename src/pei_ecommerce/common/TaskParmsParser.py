class TaskParmsParser:
    def __init__(self, argv: list[str]):
        self.argv = argv

    def parse(self) -> dict[str, str | None]:
        params: dict[str, str | None] = {}
        for i in self.argv:
            if "=" in i:
                key, value = i.split("=", 1)
                params[key.lstrip("--")] = value
            else:
                params[i.lstrip("--")] = None
        

        return params
