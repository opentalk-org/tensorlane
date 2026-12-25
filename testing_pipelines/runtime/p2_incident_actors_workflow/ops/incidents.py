import random
from dataclasses import replace

from ops._types import IncidentRecord, IncidentSummary

# The simulated pager times out at random. A retry runs in a fresh process with
# the actor's last good state, so no attempt can count the failures before it.
PAGER_TIMEOUT_RATE = 0.02


class IncidentStateMachine:
    def __init__(self):
        self.incidents: dict[str, IncidentRecord] = {}
        self.call_count = 0

    def __call__(
        self, alert_id: str, service: str, priority: str, score: float, action: str = "open"
    ) -> IncidentRecord:
        if action == "escalate":
            return self.escalate(alert_id, 5.0)
        if action == "resolve":
            return self.resolve(alert_id, "service recovered")
        if action == "notify":
            self.flaky_notify(alert_id)
            return self.incidents[alert_id]
        if action != "open":
            raise ValueError(f"unknown incident action {action}")
        incident_id = f"INC-{alert_id}"
        if incident_id not in self.incidents:
            self.call_count += 1
            self.incidents[incident_id] = IncidentRecord(
                incident_id, service, priority, score, "open", 0, None
            )
        return self.incidents[incident_id]

    def escalate(self, inc_id: str, delta: float) -> IncidentRecord:
        incident = self.incidents[inc_id]
        if incident.status == "resolved":
            raise ValueError(f"incident {inc_id} is closed")
        score = round(min(100.0, incident.score + delta), 2)
        self.call_count += 1
        self.incidents[inc_id] = replace(
            incident,
            score=score,
            priority="P1" if score >= 85 else incident.priority,
            status="escalated",
            escalations=incident.escalations + 1,
        )
        return self.incidents[inc_id]

    def resolve(self, inc_id: str, resolution: str) -> IncidentRecord:
        incident = self.incidents[inc_id]
        self.call_count += 1
        self.incidents[inc_id] = replace(incident, status="resolved", resolution=resolution)
        return self.incidents[inc_id]

    def flaky_notify(self, inc_id: str, permanent: bool = False) -> str:
        self.call_count += 1
        if permanent:
            raise ValueError(f"pager webhook rejected {inc_id}")
        if random.random() < PAGER_TIMEOUT_RATE:
            raise RuntimeError(f"transient pager timeout for {inc_id}")
        return f"notified:{inc_id}"

    def checkpoint(self) -> tuple[list[IncidentRecord], int]:
        return list(self.incidents.values()), self.call_count

    def restore(self, state: tuple[list[IncidentRecord], int]) -> None:
        incidents, self.call_count = state
        self.incidents = {r.id: r for r in incidents}

    def summary(self) -> IncidentSummary:
        resolved = sum(record.status == "resolved" for record in self.incidents.values())
        return IncidentSummary(
            len(self.incidents), len(self.incidents) - resolved, resolved, self.call_count
        )
