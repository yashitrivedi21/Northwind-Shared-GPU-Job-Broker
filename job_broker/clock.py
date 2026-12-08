class SimulatedClock:
    def __init__(self, now_minutes: int = 0):
        self.now_minutes = now_minutes

    def now(self) -> int:
        return self.now_minutes

    def advance(self, minutes: int) -> int:
        if minutes < 0:
            raise ValueError("Cannot move simulated time backwards")
        self.now_minutes += minutes
        return self.now_minutes

    def set(self, now_minutes: int) -> int:
        if now_minutes < self.now_minutes:
            raise ValueError("Cannot move simulated time backwards")
        self.now_minutes = now_minutes
        return self.now_minutes
